namespace Polars.FSharp.Tests

open System
open Xunit
open Kaminari.Samidare.Sql

/// The SQL parser: how it groups what a recursive-descent reader can get wrong, what it keeps of the text for the
/// binder, and its error messages. Grouping is checked through SqlFormat, which parenthesizes every compound
/// expression; the TPC-DS texts are checked against DuckDB (Polars.CSharp.Linq.Tests, TpcdsSqlParseTests).
module SqlParserTests =

    let private query text = SqlParser.parseQuery SqlDialect.Standard text
    let private formatted text = SqlFormat.query (query text)
    let private expr text = SqlFormat.expression (SqlParser.parseExpression SqlDialect.Standard text)

    let private fails (text: string) =
        Assert.Throws<SqlException>(fun () -> query text |> ignore)

    let private selectOf (q: SqlQuery) =
        match q.Body with
        | SqlQueryBody.Select s -> s
        | other -> failwithf "not a SELECT: %A" other

    let private firstItem text =
        match (selectOf (query text)).Items with
        | SqlSelectItem.Expr(e, _) :: _ -> e
        | other -> failwithf "unexpected items %A" other

    [<Fact>]
    let ``CROSS APPLY and OUTER APPLY are joins with a LATERAL query`` () =
        Assert.Equal(formatted "SELECT 1 FROM a CROSS JOIN LATERAL (SELECT b.x FROM b) AS v", formatted "SELECT 1 FROM a CROSS APPLY (SELECT b.x FROM b) v")
        Assert.Equal(formatted "SELECT 1 FROM a LEFT JOIN LATERAL (SELECT b.x FROM b) AS v(y) ON TRUE", formatted "SELECT 1 FROM a outer apply (SELECT b.x FROM b) v(y)")
        // Printed as it is read.
        let text = formatted "SELECT 1 FROM a, LATERAL (SELECT b.x FROM b) v LEFT JOIN c ON v.x = c.x"
        Assert.Contains("LATERAL (", text)
        Assert.Equal(text, formatted text)
        // APPLY alone is a name.
        Assert.Equal(formatted "SELECT 1 FROM a AS APPLY CROSS JOIN b", formatted "SELECT 1 FROM a APPLY CROSS JOIN b")

    // ----------------------------------------------------------------------------------------------------------
    // Precedence
    // ----------------------------------------------------------------------------------------------------------

    [<Fact>]
    let ``Operators group by precedence, loosest first`` () =
        Assert.Equal("(a OR (b AND (NOT (c = ((d + (e * (-f))) || g)))))", expr "a OR b AND NOT c = d + e * -f || g")
        Assert.Equal("((a - b) - c)", expr "a - b - c")
        Assert.Equal("((NOT a) AND b)", expr "NOT a AND b")
        Assert.Equal("((a / b) % c)", expr "a / b % c")
        Assert.Equal("((a + b) * c)", expr "(a + b) * c")

    [<Fact>]
    let ``BETWEEN takes its AND before a logical AND`` () =
        Assert.Equal("((a BETWEEN 1 AND (2 + 3)) AND b)", expr "a BETWEEN 1 AND 2 + 3 AND b")
        Assert.Equal("((a NOT BETWEEN 1 AND 2) OR b)", expr "a NOT BETWEEN 1 AND 2 OR b")

    [<Fact>]
    let ``Prefix NOT negates a comparison, infix NOT belongs to IN, LIKE and BETWEEN`` () =
        Assert.Equal("(NOT (a IN (1, 2)))", expr "NOT a IN (1, 2)")
        Assert.Equal("(a NOT IN (1, 2))", expr "a NOT IN (1, 2)")
        Assert.Equal("(a NOT LIKE 'x!%%' ESCAPE '!')", expr "a NOT LIKE 'x!%%' ESCAPE '!'")
        Assert.Equal("(NOT (EXISTS (SELECT 1)))", expr "NOT EXISTS (SELECT 1)")
        Assert.Equal("((a IS NOT NULL) AND (NOT (b IS NULL)))", expr "a IS NOT NULL AND NOT b IS NULL")
        Assert.Equal("(a IS NOT DISTINCT FROM (b + 1))", expr "a IS NOT DISTINCT FROM b + 1")

    [<Fact>]
    let ``Comparisons do not chain`` () =
        let e = fails "SELECT a = b = c"
        Assert.StartsWith("Comparisons do not chain: '=' follows a comparison (line 1, column 14)", e.Message)
        Assert.Contains("Add parentheses", e.Message)
        Assert.Equal("((a = b) = c)", expr "(a = b) = c")

    // ----------------------------------------------------------------------------------------------------------
    // Clauses
    // ----------------------------------------------------------------------------------------------------------

    [<Fact>]
    let ``An alias without AS stops at a keyword`` () =
        Assert.Equal(
            "(SELECT a AS x FROM (t AS y LEFT JOIN u ON (y.k = u.k)) WHERE (x > 1)) UNION (SELECT b FROM v) ORDER BY x DESC LIMIT 5",
            formatted "select a x from t y left join u on y.k = u.k where x > 1 union select b from v order by x desc limit 5")
        Assert.Equal("SELECT a FROM t AS s GROUP BY a", formatted "SELECT a FROM t s GROUP BY a")

    [<Fact>]
    let ``JOIN binds before the comma`` () =
        Assert.Equal("SELECT * FROM a, (b JOIN c ON (b.x = c.x)), d", formatted "SELECT * FROM a, b JOIN c ON b.x = c.x, d")
        Assert.Equal("SELECT * FROM ((a CROSS JOIN b) FULL JOIN c USING (k))", formatted "SELECT * FROM a CROSS JOIN b FULL OUTER JOIN c USING (k)")

    [<Fact>]
    let ``A leading parenthesis opens a query, a join or an expression`` () =
        Assert.Equal("SELECT * FROM (SELECT 1) AS s, (t JOIN u ON (t.a = u.a))", formatted "SELECT * FROM (SELECT 1) s, (t JOIN u ON t.a = u.a)")
        Assert.Equal("SELECT ((SELECT 1) + 1), ((SELECT 2))", formatted "SELECT ((SELECT 1) + 1), ((SELECT 2))")
        Assert.Equal("SELECT * FROM (((SELECT 1)) UNION ALL ((SELECT 2))) AS z", formatted "SELECT * FROM ((SELECT 1) UNION ALL (SELECT 2)) z")
        Assert.Equal("SELECT (a IN (SELECT b FROM t))", formatted "SELECT a IN (SELECT b FROM t)")
        Assert.Equal("SELECT (a IN (((SELECT b FROM t)) UNION ((SELECT c FROM u))))", formatted "SELECT a IN ((SELECT b FROM t) UNION (SELECT c FROM u))")

    [<Fact>]
    let ``Special forms: IS TRUE, SUBSTRING FROM, LEFT and RIGHT as functions, unquoted intervals`` () =
        Assert.Equal("SELECT (a IS NOT DISTINCT FROM TRUE), (b IS DISTINCT FROM FALSE), (c IS NULL)", formatted "SELECT a IS TRUE, b IS NOT FALSE, c IS UNKNOWN")
        Assert.Equal("SELECT SUBSTRING(s, 2, 3), substring(s, 2)", formatted "SELECT SUBSTRING(s FROM 2 FOR 3), substring(s FROM 2)")
        Assert.Equal("SELECT LEFT(s, 2), right(s, 1) FROM (t LEFT JOIN u ON (t.a = u.a))", formatted "SELECT LEFT(s, 2), right(s, 1) FROM t LEFT JOIN u ON t.a = u.a")
        Assert.Equal("SELECT (d + INTERVAL '5' DAY)", formatted "SELECT d + INTERVAL 5 DAY")

    [<Fact>]
    let ``VALUES is a query of rows`` () =
        Assert.Equal("SELECT * FROM (VALUES (1, 'a'), (2, NULL)) AS v(x, y)", formatted "SELECT * FROM (VALUES (1, 'a'), (2, NULL)) v(x, y)")
        Assert.Equal("(VALUES (1)) UNION ALL (SELECT 2)", formatted "VALUES (1) UNION ALL SELECT 2")
        // Before no parenthesis, VALUES is a name.
        Assert.Equal("SELECT * FROM values", formatted "SELECT * FROM values")

    [<Fact>]
    let ``A comparison quantified by ANY, SOME or ALL takes a query or a list`` () =
        Assert.Equal("SELECT * FROM t WHERE (a > ANY (SELECT b FROM u))", formatted "SELECT * FROM t WHERE a > ANY (SELECT b FROM u)")
        Assert.Equal("SELECT * FROM t WHERE (a <= ANY (SELECT b FROM u))", formatted "SELECT * FROM t WHERE a <= some (SELECT b FROM u)")
        Assert.Equal("SELECT * FROM t WHERE (a <> ALL (SELECT b FROM u))", formatted "SELECT * FROM t WHERE a != ALL (SELECT b FROM u)")
        // Of a list it is read as what it stands for.
        Assert.Equal("SELECT * FROM t WHERE (a IN (1, 2))", formatted "SELECT * FROM t WHERE a = any([1, 2])")
        Assert.Equal("SELECT * FROM t WHERE (a NOT IN (1, 2))", formatted "SELECT * FROM t WHERE a <> all([1, 2])")
        Assert.Equal("SELECT * FROM t WHERE ((a > 1) AND (a > 2))", formatted "SELECT * FROM t WHERE a > all([1, 2])")

    [<Fact>]
    let ``INTERSECT binds before UNION, and ORDER BY and LIMIT end the whole set operation`` () =
        Assert.Equal(
            "(SELECT 1) UNION ((SELECT 2) INTERSECT (SELECT 3)) ORDER BY 1 LIMIT 2",
            formatted "SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 ORDER BY 1 LIMIT 2")
        Assert.Equal("((SELECT 1) EXCEPT ALL (SELECT 2)) UNION (SELECT 3)", formatted "SELECT 1 EXCEPT ALL SELECT 2 UNION DISTINCT SELECT 3")

    [<Fact>]
    let ``GROUP BY reads sets, ROLLUP, CUBE and GROUPING SETS`` () =
        let s = selectOf (query "SELECT a FROM t GROUP BY ROLLUP (a, b), (c, d), (e + 1) * 2, (f), ()")
        match s.GroupBy with
        | [ SqlGroupingItem.Rollup([ SqlGroupingItem.Expr _; SqlGroupingItem.Expr _ ], _)
            SqlGroupingItem.Set([ _; _ ], _)
            SqlGroupingItem.Expr { Kind = SqlExprKind.Binary(SqlBinaryOp.Multiply, _, _) }
            SqlGroupingItem.Expr { Kind = SqlExprKind.Column _ }
            SqlGroupingItem.Set([], _) ] -> ()
        | other -> failwithf "unexpected %A" other
        Assert.Equal(
            "SELECT a FROM t GROUP BY GROUPING SETS ((a, b), a, ()), CUBE (a, b)",
            formatted "SELECT a FROM t GROUP BY GROUPING SETS ((a, b), (a), ()), CUBE (a, b)")

    [<Fact>]
    let ``WITH, derived tables without an alias, OFFSET and FETCH`` () =
        Assert.Equal(
            "WITH c(x) AS (SELECT 1) SELECT * FROM c, (SELECT 2) LIMIT 3 OFFSET 1",
            formatted "WITH c (x) AS (SELECT 1) SELECT * FROM c, (SELECT 2) OFFSET 1 ROWS FETCH FIRST 3 ROWS ONLY")
        match (selectOf (query "SELECT * FROM (SELECT 1)")).From with
        | [ SqlTableRef.Derived(_, None, _) ] -> ()
        | other -> failwithf "unexpected %A" other

    // ----------------------------------------------------------------------------------------------------------
    // What the tree keeps for the binder
    // ----------------------------------------------------------------------------------------------------------

    [<Fact>]
    let ``Numbers keep their text and kind`` () =
        let items = (selectOf (query "SELECT 1, 1.000, .5, 2., 1e3, 2.5E-2")).Items
        let literals =
            items |> List.map (function
                | SqlSelectItem.Expr({ Kind = SqlExprKind.Literal l }, _) -> l
                | other -> failwithf "unexpected %A" other)
        Assert.Equal<SqlLiteral list>(
            [ SqlLiteral.Integer "1"; SqlLiteral.Decimal "1.000"; SqlLiteral.Decimal ".5"; SqlLiteral.Decimal "2."
              SqlLiteral.Float "1e3"; SqlLiteral.Float "2.5E-2" ],
            literals)

    [<Fact>]
    let ``Names remember whether they were quoted`` () =
        match (selectOf (query "SELECT T.\"Mixed \"\"q\"\"\" AS \"30 days\", b x FROM t AS T")).Items with
        | [ SqlSelectItem.Expr({ Kind = SqlExprKind.Column [ t; c ] }, Some quotedAlias); SqlSelectItem.Expr(_, Some plainAlias) ] ->
            Assert.Equal(("T", false), (t.Text, t.Quoted))
            Assert.Equal(("Mixed \"q\"", true), (c.Text, c.Quoted))
            Assert.Equal(("30 days", true), (quotedAlias.Text, quotedAlias.Quoted))
            Assert.Equal(("x", false), (plainAlias.Text, plainAlias.Quoted))
        | other -> failwithf "unexpected %A" other

    [<Fact>]
    let ``Order items keep written and default directions and null orders`` () =
        let q = query "SELECT a FROM t ORDER BY a, b DESC NULLS FIRST, c ASC NULLS LAST"
        Assert.Equal<(SqlSortDirection * SqlNullOrder) list>(
            [ SqlSortDirection.Default, SqlNullOrder.Default
              SqlSortDirection.Descending, SqlNullOrder.First
              SqlSortDirection.Ascending, SqlNullOrder.Last ],
            q.OrderBy |> List.map (fun o -> o.Direction, o.Nulls))

    [<Fact>]
    let ``Stars, DISTINCT aggregates, casts and windows`` () =
        match (selectOf (query "SELECT *, t.*, count(*), count(DISTINCT x) FROM t")).Items with
        | [ SqlSelectItem.Wildcard(None, _, _)
            SqlSelectItem.Wildcard(Some [ { Text = "t" } ], _, _)
            SqlSelectItem.Expr({ Kind = SqlExprKind.Function { Star = true; Arguments = [] } }, None)
            SqlSelectItem.Expr({ Kind = SqlExprKind.Function { Distinct = true; Arguments = [ _ ] } }, None) ] -> ()
        | other -> failwithf "unexpected %A" other
        match (firstItem "SELECT TRY_CAST(a AS DECIMAL(7, 2))").Kind with
        | SqlExprKind.Cast(_, { Name = "DECIMAL"; Parameters = [ 7; 2 ] }, true) -> ()
        | other -> failwithf "unexpected %A" other
        match (firstItem "SELECT CAST(a AS double precision)").Kind with
        | SqlExprKind.Cast(_, { Name = "DOUBLE PRECISION"; Parameters = [] }, false) -> ()
        | other -> failwithf "unexpected %A" other
        Assert.Equal(
            "SELECT sum(x) OVER (PARTITION BY a ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), rank() OVER (ORDER BY y DESC)",
            formatted "SELECT sum(x) OVER (PARTITION BY a ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), rank() OVER (ORDER BY y DESC)")

    [<Fact>]
    let ``IGNORE NULLS goes inside the parentheses or after them, RESPECT NULLS is the default`` () =
        let ignores text =
            match (firstItem text).Kind with
            | SqlExprKind.Function call -> call.IgnoreNulls
            | other -> failwithf "unexpected %A" other
        Assert.True(ignores "SELECT lag(x, 2, 0 IGNORE NULLS) OVER (ORDER BY d)")
        Assert.True(ignores "SELECT lag(x) ignore nulls OVER (ORDER BY d)")
        Assert.False(ignores "SELECT lag(x RESPECT NULLS) OVER (ORDER BY d)")
        Assert.False(ignores "SELECT lag(x) RESPECT NULLS OVER (ORDER BY d)")
        Assert.Equal("SELECT last_value(x IGNORE NULLS) OVER (ORDER BY d)", formatted "SELECT last_value(x) IGNORE NULLS OVER (ORDER BY d)")
        Assert.StartsWith("IGNORE NULLS or RESPECT NULLS is written once", (fails "SELECT lag(x IGNORE NULLS) RESPECT NULLS OVER (ORDER BY d)").Message)

    [<Fact>]
    let ``Typed literals, CASE and EXTRACT`` () =
        Assert.Equal("(DATE '2000-01-01' + INTERVAL '5' DAY)", expr "date '2000-01-01' + interval '5' day")
        Assert.Equal("(CASE a WHEN 1 THEN 'x' ELSE 'y' END)", expr "CASE a WHEN 1 THEN 'x' ELSE 'y' END")
        Assert.Equal("(CASE WHEN (a > 1) THEN 'it''s' END)", expr "CASE WHEN a > 1 THEN 'it''s' END")
        Assert.Equal("EXTRACT(YEAR FROM d)", expr "extract(year from d)")

    [<Fact>]
    let ``Spans cover the text of each node`` () =
        let text = "SELECT  a + b  FROM t"
        let e = firstItem text
        Assert.Equal("a + b", text.Substring(e.Span.Start, e.Span.Length))
        let q = query "  SELECT 1  "
        Assert.Equal({ Start = 2; Length = 8 }, q.Span)

    // ----------------------------------------------------------------------------------------------------------
    // Errors
    // ----------------------------------------------------------------------------------------------------------

    [<Fact>]
    let ``UNPIVOT is written out behind its table`` () =
        Assert.Equal(
            "SELECT * FROM t UNPIVOT (v FOR n IN (a, (b * 2) AS 'c', * EXCLUDE (d)))",
            formatted("UNPIVOT t ON a, b * 2 AS c, * EXCLUDE d INTO NAME n VALUE v").Replace("\n", " "))
        Assert.Equal(
            "SELECT * FROM (t JOIN u ON (t.a = u.a)) UNPIVOT INCLUDE NULLS (v FOR n IN (a AS 'it''s')) AS w(x)",
            formatted("SELECT * FROM (t JOIN u ON t.a = u.a) UNPIVOT INCLUDE NULLS (v FOR n IN (a AS 'it''s')) w(x)").Replace("\n", " "))

    [<Fact>]
    let ``PIVOT is written out behind its table`` () =
        Assert.Equal(
            "SELECT * FROM t PIVOT (sum(x) AS s, count(*) FOR y IN (1, 2 AS 'b') (q || 'z') IN ('c') GROUP BY k, t.l)",
            formatted("PIVOT t ON y IN (1, 2 AS b), q || 'z' IN ('c') USING sum(x) AS s, count(*) GROUP BY k, t.l").Replace("\n", " "))
        Assert.Equal(
            "SELECT * FROM t PIVOT (max(x) FOR y IN (1)) AS p UNPIVOT (v FOR n IN (a))",
            formatted("SELECT * FROM t PIVOT (max(x) FOR y IN (1)) p UNPIVOT (v FOR n IN (a))").Replace("\n", " "))

    [<Fact>]
    let ``A misspelt keyword is named`` () =
        let e = fails "SELECT a\nFORM t"
        Assert.Equal(
            String.Join(
                "\n",
                [ "Expected the end of the text after the query, found 't' (line 2, column 6)"
                  "  2 | FORM t"
                  "    |      ^"
                  "Did you mean FROM? 'FORM' was read as an alias of what precedes it." ]),
            e.Message.Replace("\r\n", "\n"))
        Assert.Equal((2, 6), (e.Line, e.Column))
        let e = fails "SELECT a FROM t WHER a > 1"
        Assert.Contains("Did you mean WHERE?", e.Message)
        let e = fails "SELECT a FROM t ORDER a"
        Assert.StartsWith("Expected BY after ORDER, found 'a'", e.Message)
        let e = fails "SELECT a FROM t JOIN u USING k"
        Assert.StartsWith("Expected '(' and the joined columns after USING, found 'k' (line 1, column 30)", e.Message)
        let e = fails "SELECT a FROM t JOIN u ON"
        Assert.StartsWith("Expected an expression, found the end of the text", e.Message)

    [<Fact>]
    let ``Unclosed text and parentheses say where they began`` () =
        let e = fails "SELECT 'abc\nFROM t"
        Assert.StartsWith("Unterminated string: no closing ' (line 1, column 8)", e.Message)
        let e = fails "SELECT (a + b FROM t"
        Assert.StartsWith("Expected ')' to close the '(' at line 1, column 8, found 'FROM'", e.Message)
        let e = fails "SELECT a /* note"
        Assert.StartsWith("Unterminated comment", e.Message)
        let e = fails "SELECT 1a"
        Assert.StartsWith("A number cannot run into a name: '1a'", e.Message)

    [<Fact>]
    let ``A keyword cannot be a name unquoted`` () =
        let e = fails "SELECT a FROM select"
        Assert.StartsWith("Expected a name for a table, found the keyword SELECT", e.Message)
        Assert.Contains("\"select\"", e.Message)
        Assert.Equal("SELECT a FROM \"select\"", formatted "SELECT a FROM \"select\"")

    [<Fact>]
    let ``A function in FROM is read, and printed as it is read`` () =
        Assert.Equal("SELECT * FROM s, unmet(s.wants, 40) WITH ORDINALITY AS u(a, n)", formatted "select * from s, unmet(s.wants, 40) with ordinality u(a, n)")

    [<Fact>]
    let ``Files, shorter forms and frames without rows are read, and printed as they are read`` () =
        Assert.Equal("SELECT * FROM 'a.csv' AS t", formatted "FROM 'a.csv' t")
        Assert.Equal("SELECT a FROM read_csv(['a', 'b'], delim := [';'], types := {'id': 'INT'})", formatted "FROM READ_CSV(['a', 'b'], DELIM = ';', types := {id: 'INT'}) SELECT a")
        Assert.Equal("SELECT * RENAME (a AS b) FROM t", formatted "SELECT * rename a AS b FROM t")
        Assert.Equal("(SELECT * FROM t) UNION ALL BY NAME (SELECT * FROM u) ORDER BY a OFFSET 1 FETCH FIRST 2 ROWS WITH TIES", formatted "TABLE t UNION ALL BY NAME FROM u ORDER BY a OFFSET 1 ROW FETCH NEXT 2 ROWS WITH TIES")
        Assert.Equal("SELECT 1000, 255, 1.25", formatted "SELECT 1_000, 0xff, 1.2_5")
        Assert.Contains("ROWS UNBOUNDED PRECEDING EXCLUDE TIES)", formatted "SELECT sum(a) OVER (ORDER BY a ROWS UNBOUNDED PRECEDING EXCLUDE TIES) FROM t")

    [<Fact>]
    let ``Rows, stars with changes, ALL and semi joins are read, and printed as they are read`` () =
        Assert.Equal("SELECT ((a, b) IN ((1, 2), (3, 4))) FROM t", formatted "SELECT (a, b) IN ((1, 2), (3, 4)) FROM t")
        Assert.Equal("SELECT * EXCLUDE (a, b) REPLACE ((c + 1) AS c), t.* EXCLUDE (d) FROM t", formatted "SELECT * exclude (a, b) replace (c + 1 AS c), t.* EXCLUDE d FROM t")
        Assert.Equal("SELECT a FROM t GROUP BY ALL ORDER BY ALL DESC NULLS LAST", formatted "SELECT a FROM t GROUP BY all ORDER BY all DESC NULLS LAST")
        Assert.Equal("SELECT a FROM ((t SEMI JOIN u ON (a = b)) ANTI JOIN v USING (a))", formatted "SELECT a FROM t semi join u ON a = b ANTI JOIN v USING (a)")
        // The words alone are names.
        Assert.Equal("SELECT semi.a FROM t AS semi", formatted "SELECT semi.a FROM t semi")
        Assert.Equal("SELECT asof.a FROM (t AS asof JOIN u AS asof USING (a))", formatted "SELECT asof.a FROM t AS asof JOIN u asof USING (a)")
        Assert.Equal("SELECT a FROM ((t ASOF JOIN u ON (b >= c)) ASOF LEFT JOIN v USING (a, b))", formatted "SELECT a FROM t asof join u ON b >= c ASOF LEFT OUTER JOIN v USING (a, b)")
        Assert.Equal("SELECT a FROM (t ASOF ANTI JOIN u ON (b >= c))", formatted "SELECT a FROM t ASOF ANTI JOIN u ON b >= c")

    [<Fact>]
    let ``Series in FROM are read, and printed as they are read`` () =
        Assert.Equal("SELECT * FROM range(1, 5, 2, type := INTEGER) WITH ORDINALITY AS g(i, n)", formatted "select * from RANGE(1, 5, Type := integer, 2) with ordinality g(i, n)")
        Assert.Equal("SELECT * FROM generate_series(3)", formatted "SELECT * FROM generate_series(3)")
        Assert.Equal("SELECT (range(a, type := SMALLINT)[1]), range FROM t", formatted "SELECT range(a, type := smallint)[1], range FROM t")
        Assert.Equal("SELECT * FROM range", formatted "SELECT * FROM range")

    [<Fact>]
    let ``Lists written out, list types, subscripts and slices are read`` () =
        Assert.Equal(expr "[1, a, NULL]", expr "ARRAY[1, a, NULL]")
        Assert.Equal(expr "CAST(a AS INTEGER[])", expr "a::integer[]")
        Assert.Equal(expr "CAST(a AS INTEGER[])", expr "CAST(a AS ARRAY<INTEGER>)")
        Assert.Equal(expr "CAST(a AS DECIMAL(7, 2)[][])", expr "CAST(a AS ARRAY(ARRAY(DECIMAL(7, 2))))")
        // Brackets after a type are the type's, with a number between them too (lists of a fixed size), as DuckDB reads them: a subscript of the cast's value stands behind parentheses.
        Assert.Equal(expr "CAST(a AS INTEGER[][1])", expr "a::integer[][1]")
        Assert.Equal("(CAST(a AS INTEGER[])[1])", expr "(a::integer[])[1]")
        Assert.Equal("CAST(a AS DOUBLE[2][3])", expr "a::double[2][3]")
        Assert.Equal(expr "CAST(m['k'] AS BIGINT)", expr "m['k']::bigint")
        Assert.Equal(expr "(a[1:2])[1]", expr "a[1:2][1]")
        // Printed as they are read: a slice with both bounds, one, none; an empty list.
        for text in [ "(a[1:(b + 1)])"; "(a[:2])"; "(a[b:])"; "(a[:])"; "[]"; "([1, 2][2])"; "CAST([] AS VARCHAR[])" ] do
            Assert.Equal(text, expr text)
        // The Spark expression profile reads none of them.
        for text in [ "[1, 2]"; "a[1:2]"; "CAST(a AS INT[])" ] do
            Assert.Throws<SqlException>(fun () -> SqlParser.parseExpression SqlDialect.SparkExpression text |> ignore) |> ignore

    [<Fact>]
    let ``Structs written out, struct types and fields are read`` () =
        Assert.Equal(expr "{'a': 1, 'b c': x}", expr "{a: 1, \"b c\": x}")
        Assert.Equal(expr "{'a': 1, 'b': x}", expr "struct_pack(a := 1, b := x)")
        for text in [ "s.a.b"; "(s.a[1]).b"; "((a + 1)).b"; "{'a': {'b': 1}}"; "struct_insert(s, a := 1, \"B c\" := x)"; "CAST(s AS STRUCT(a INTEGER, \"B\" STRUCT(c DECIMAL(7, 2))[])[])" ] do
            Assert.Equal(expr text, expr (expr text))
        Assert.Equal("CAST(s AS STRUCT(a INTEGER, b VARCHAR[]))", expr "s::struct(a integer, b varchar[])")
        // A field of a cast's value stands behind it, one of a cast to a list's item behind parentheses.
        Assert.Equal(expr "(CAST(s AS STRUCT(a INTEGER))).a", expr "s::struct(a integer).a")
        // The Spark expression profile reads none of them.
        for text in [ "{'a': 1}"; "(s).a"; "CAST(s AS STRUCT(a INT))" ] do
            Assert.Throws<SqlException>(fun () -> SqlParser.parseExpression SqlDialect.SparkExpression text |> ignore) |> ignore

    [<Fact>]
    let ``Casts by ::, TRIM and POSITION, FILTER, WITHIN GROUP, the WINDOW clause, QUALIFY and NATURAL joins are read`` () =
        // x::type is a cast, tighter than a sign and than arithmetic.
        Assert.Equal(expr "-(CAST(a AS INTEGER)) + CAST(CAST(b AS DECIMAL(7, 2)) AS BIGINT)", expr "-a::integer + b::decimal(7,2)::bigint")
        Assert.Equal(expr "CAST(m['k'] AS DOUBLE PRECISION)", expr "m['k']::double precision")
        // The ISO forms are the functions.
        Assert.Equal(expr "ltrim(s, 'x')", expr "TRIM(LEADING 'x' FROM s)")
        Assert.Equal(expr "rtrim(s)", expr "trim(trailing from s)")
        Assert.Equal(expr "trim(s, 'xy')", expr "TRIM('xy' FROM s)")
        Assert.Equal(expr "trim(s, 'xy')", expr "TRIM(BOTH 'xy' FROM s)")
        Assert.Equal(expr "strpos(s, 'a' || b)", expr "POSITION('a' || b IN s)")
        Assert.Equal(expr "quantile_cont(x, 0.5)", expr "percentile_cont(0.5) WITHIN GROUP (ORDER BY x)")
        Assert.Equal(expr "list_has_any(a, b || c) AND list_has_all(b, a)", expr "a && (b || c) AND a <@ b")
        Assert.Equal(expr "mode(x ORDER BY x DESC)", expr "mode() WITHIN GROUP (ORDER BY x DESC)")
        Assert.Equal(expr "list_has_all(a, b)", expr "a @> b")
        // Printed as they are read.
        for text in
            [ "SELECT count(*) FILTER (WHERE (a > 1)) OVER (PARTITION BY b) FROM t"
              "SELECT sum(x) OVER w, rank() OVER (w ORDER BY y) FROM t WINDOW w AS (PARTITION BY a), v AS (w ORDER BY b ROWS UNBOUNDED PRECEDING) QUALIFY (rank() OVER v = 1)"
              "SELECT list_zip(a := t.a, n := b, f3 := [1], TRUE) FROM t"
              "SELECT x, i FROM (t CROSS JOIN UNNEST(a) WITH ORDINALITY AS u(x, i))"
              "SELECT DISTINCT ON (a, (b + 1)) c FROM t"
              "SELECT unnest(a) FROM (t CROSS JOIN UNNEST(a, b) AS u(x, y))"
              "SELECT list_transform(a, (x, i) -> (x + i)) FROM t"
              "SELECT a FROM (t NATURAL JOIN u)"
              "SELECT a FROM ((t NATURAL LEFT JOIN u) NATURAL FULL JOIN v)" ] do
            Assert.Equal(text, formatted text)
        // The Spark expression profile reads none of them.
        let spark text = (Assert.Throws<SqlException>(fun () -> SqlParser.parseExpression SqlDialect.SparkExpression text |> ignore)).Message
        Assert.StartsWith("The :: cast is not supported", spark "a::int")
        Assert.StartsWith("FILTER clauses are not supported", spark "count(a) FILTER (WHERE a > 1)")
        Assert.StartsWith("Named windows are not supported", spark "sum(a) OVER w")

    /// An expression whose parameters are written as `<name>`.
    let private withValues (text: string) =
        let value (t: SqlToken) = SqlExprKind.Literal(SqlLiteral.Parameter($"<{t.Text}>", Kaminari.Samidare.IR.LiteralValue.Int32 1))
        match (selectOf (match fst (SqlParser.parseRowsWith [||] value ("SELECT " + text)) with SqlStatement.Query query -> query | _ -> failwith "no query")).Items with
        | [ SqlSelectItem.Expr(e, _) ] -> SqlFormat.expression e
        | other -> failwithf "unexpected items %A" other

    /// @ $ ? -> ->> <- <@ @> <-> :: : [] () and lambdas have no standard, and meet: each text has one reading, with spaces and without.
    [<Theory>]
    [<InlineData("j -> 'a' ->> 'b'", "json_extract_string(json_extract(j, 'a'), 'b')")>]
    [<InlineData("j->'a'->>'b'", "json_extract_string(json_extract(j, 'a'), 'b')")>]
    [<InlineData("j ->> 'a' = '1' AND b", "((json_extract_string(j, 'a') = '1') AND b)")>]
    [<InlineData("'x' || j ->> 'a' || 'y'", "(('x' || json_extract_string(j, 'a')) || 'y')")>]
    [<InlineData("1 + j -> 0 * 2", "(1 + (json_extract(j, 0) * 2))")>]
    [<InlineData("j->-1", "json_extract(j, (-1))")>]
    [<InlineData("a - j->1", "(a - json_extract(j, 1))")>]
    [<InlineData("a->1-1", "(json_extract(a, 1) - 1)")>]
    [<InlineData("(j ->> 'a')::INTEGER", "CAST(json_extract_string(j, 'a') AS INTEGER)")>]
    [<InlineData("j::VARCHAR -> 'a'", "json_extract(CAST(j AS VARCHAR), 'a')")>]
    [<InlineData("l[1] -> 'a'", "json_extract((l[1]), 'a')")>]
    [<InlineData("l[a->0:$b]", "(l[json_extract(a, 0):<b>])")>]
    [<InlineData("[$a:$b]", null)>]
    [<InlineData("l[$a:$b]", "(l[<a>:<b>])")>]
    [<InlineData("l[?:?]", "(l[<1>:<2>])")>]
    [<InlineData("j -> $k", "json_extract(j, <k>)")>]
    [<InlineData("j->$1", "json_extract(j, <1>)")>]
    [<InlineData("j->?", "json_extract(j, <1>)")>]
    [<InlineData("j->>@k", "json_extract_string(j, <k>)")>]
    [<InlineData("x<@low", "(x < <low>)")>]
    [<InlineData("x<$low", "(x < <low>)")>]
    [<InlineData("x<?", "(x < <1>)")>]
    [<InlineData("x <@ low", "list_has_all(low, x)")>]
    [<InlineData("x @>@low", "list_has_all(x, <low>)")>]
    [<InlineData("x@>$low", "list_has_all(x, <low>)")>]
    [<InlineData("n-$1", "(n - <1>)")>]
    [<InlineData("$1-$2", "(<1> - <2>)")>]
    [<InlineData("-?+?", "((-<1>) + <2>)")>]
    [<InlineData("?::DATE", "CAST(<1> AS DATE)")>]
    [<InlineData("$1::DATE", "CAST(<1> AS DATE)")>]
    [<InlineData("a$1+$b", "(a$1 + <b>)")>]
    [<InlineData("$$?$$||?", "('?' || <1>)")>]
    [<InlineData("$t$$1$t$||$1", "('$1' || <1>)")>]
    [<InlineData("$$a$$$$b$$", null)>]
    [<InlineData("list_transform(l, x -> x -> 'a')", "list_transform(l, x -> json_extract(x, 'a'))")>]
    [<InlineData("list_transform(l, x->x->>'a'||$b)", "list_transform(l, x -> (json_extract_string(x, 'a') || <b>))")>]
    [<InlineData("list_transform(l, (x, i) -> x -> i)", "list_transform(l, (x, i) -> json_extract(x, i))")>]
    [<InlineData("list_transform(l, lambda x: x -> 'a')", "list_transform(l, x -> json_extract(x, 'a'))")>]
    [<InlineData("list_filter(l, lambda x: x[1:2] = $a)", "list_filter(l, x -> ((x[1:2]) = <a>))")>]
    [<InlineData("list_transform(j -> 'a', x -> x)", "list_transform(json_extract(j, 'a'), x -> x)")>]
    [<InlineData("lower(j -> 'a')", "lower(json_extract(j, 'a'))")>]
    [<InlineData("coalesce(b, j -> 'a')", "coalesce(b, json_extract(j, 'a'))")>]
    [<InlineData("lower((j) -> 'a')", "lower(json_extract(j, 'a'))")>]
    [<InlineData("coalesce(b, (j) ->> 'a')", "coalesce(b, json_extract_string(j, 'a'))")>]
    [<InlineData("j -> 'a' AT TIME ZONE 'UTC'", "timezone('UTC', json_extract(j, 'a'))")>]
    [<InlineData("a <-> b -> 0", "(a <-> json_extract(b, 0))")>]
    [<InlineData("CASE WHEN a THEN j -> 'a' ELSE ? END", "(CASE WHEN a THEN json_extract(j, 'a') ELSE <1> END)")>]
    [<InlineData("? ? 'a'", null)>]
    [<InlineData("j ?| l", null)>]
    [<InlineData("j -> 'a'::INTEGER", null)>]
    [<InlineData("j -> 'a'[1]", null)>]
    [<InlineData("j ->", null)>]
    [<InlineData("->> 'a'", null)>]
    let ``Signs beside each other have one reading`` (text: string) (expected: string) =
        if isNull expected then Assert.Throws<SqlException>(fun () -> withValues text |> ignore) |> ignore
        else
            Assert.Equal(expected, withValues text)

    [<Fact>]
    let ``Backticks quote names in the Spark expression dialect only`` () =
        let spark = SqlParser.parseExpression SqlDialect.SparkExpression "`a b` > 0"
        Assert.Equal("(\"a b\" > 0)", SqlFormat.expression spark)
        let e = Assert.Throws<SqlException>(fun () -> SqlParser.parseExpression SqlDialect.Standard "`a b` > 0" |> ignore)
        Assert.StartsWith("Unexpected character '`'", e.Message)
        Assert.Contains("double quotes", e.Message)

    [<Fact>]
    let ``Nesting beyond the limit is refused, not a stack overflow`` () =
        let deep = "SELECT " + String('(', 1000) + "1" + String(')', 1000)
        Assert.StartsWith("The text nests deeper than", (fails deep).Message)
        let deepQuery = String.replicate 300 "SELECT * FROM (" + "SELECT 1" + String(')', 300)
        Assert.StartsWith("The text nests deeper than", (fails deepQuery).Message)
        let rollups = "SELECT a FROM t GROUP BY " + String.replicate 1000 "ROLLUP (" + "a" + String(')', 1000)
        Assert.StartsWith("The text nests deeper than", (fails rollups).Message)

    /// A parenthesis before SELECT is read ahead once per position: nested scalar subqueries in parentheses take
    /// linear time, not time doubling per level.
    [<Fact>]
    let ``Parenthesized subqueries nest in linear time`` () =
        let nested levels = "SELECT " + String.replicate levels "((SELECT " + "1" + String.replicate levels "))"
        let watch = Diagnostics.Stopwatch.StartNew()
        let q = query (nested 40)
        Assert.True(watch.ElapsedMilliseconds < 2000L, $"took {watch.ElapsedMilliseconds} ms")
        Assert.StartsWith("SELECT ((SELECT ((SELECT", SqlFormat.query q)
