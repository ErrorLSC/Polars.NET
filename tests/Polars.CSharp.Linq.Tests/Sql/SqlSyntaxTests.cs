#nullable enable
using Kaminari.Samidare.Sql;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// Forms of SQL beyond TPC-DS's, run on Polars against DuckDB over the same rows: casts written `x::type`, TRIM and
/// POSITION as ISO writes them, FILTER on aggregates, the WINDOW clause, QUALIFY, NATURAL joins and WITHIN GROUP.
/// </summary>
[Trait("Category", "Sql")]
[Collection(SqlTables.Collection)]
public class SqlSyntaxTests
{
    [Theory]
    [MemberData(nameof(SqlCases.Syntax), MemberType = typeof(SqlCases))]
    public void Gives_DuckDBs_rows(string sql)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = SqlOracle.DuckDbRows(dir, sql);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = SqlOracle.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    /// A frame on a window built on another: the window written out. (DuckDB 1.5 loses the first window's partition
    /// there, so its rows for the written-out window are the expected ones.)
    [Fact]
    public void A_frame_on_a_window_built_on_another()
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = SqlOracle.DuckDbRows(dir, "SELECT g, o, sum(o) OVER (PARTITION BY g ORDER BY o ROWS UNBOUNDED PRECEDING) AS h FROM t ORDER BY g, o");
        var actual = TpcdsSqlResultTests.Run(catalog, "SELECT g, o, sum(o) OVER (w2 ROWS UNBOUNDED PRECEDING) AS h FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY o) ORDER BY g, o");
        Assert.Null(SqlOracle.Difference(expected, actual));
        Assert.Equal(expected.Count, actual.Count);
    }

    /// What these forms do not take, each said by name.
    [Theory]
    [InlineData("SELECT sum(o) OVER w FROM t", "No window named w in this query")]
    [InlineData("SELECT sum(o) OVER (w ORDER BY o) FROM t WINDOW v AS (PARTITION BY g)", "No window named w in this query")]
    [InlineData("SELECT sum(o) OVER (w PARTITION BY o) FROM t WINDOW w AS (PARTITION BY g)", "A window over w cannot partition again")]
    [InlineData("SELECT sum(o) OVER (w ORDER BY g) FROM t WINDOW w AS (ORDER BY o)", "A window over w cannot order again")]
    [InlineData("SELECT sum(o) OVER (w ROWS UNBOUNDED PRECEDING) FROM t WINDOW w AS (ORDER BY o ROWS 1 PRECEDING)", "A window over w cannot take another frame")]
    [InlineData("SELECT sum(o) OVER w FROM t WINDOW w AS (ORDER BY o), w AS (ORDER BY g)", "The window w is defined twice")]
    [InlineData("SELECT (SELECT sum(o) OVER w FROM u) FROM t WINDOW w AS (ORDER BY o)", "No window named w in this query")]
    [InlineData("SELECT upper(s) FILTER (WHERE o > 1) FROM t", "FILTER is for aggregates, not upper()")]
    [InlineData("SELECT g FROM t QUALIFY o", "QUALIFY needs a condition")]
    [InlineData("SELECT sum(*) FILTER (WHERE o > 1) FROM t", "sum(*) is not an aggregate; only count(*) is")]
    [InlineData("SELECT count_if(DISTINCT o > 1) FROM t", "count_if(DISTINCT ...) is not supported")]
    [InlineData("SELECT * FROM t NATURAL JOIN (SELECT label FROM u) v", "NATURAL JOIN: the two sides share no column name")]
    [InlineData("SELECT max(o) WITHIN GROUP (ORDER BY o) FROM t", "WITHIN GROUP is read after percentile_cont() and percentile_disc() only")]
    [InlineData("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY o DESC) FROM t", "WITHIN GROUP orders ascending here")]
    [InlineData("SELECT quantile_cont(o, 1.5) FROM t", "The fraction of quantile_cont() is between 0 and 1")]
    [InlineData("SELECT ntile(0) OVER (ORDER BY o) FROM t", "ntile() takes the number of buckets")]
    [InlineData("SELECT percent_rank() OVER (PARTITION BY g) FROM t", "percent_rank() needs ORDER BY in its window")]
    [InlineData("SELECT ntile(2) FROM t", "ntile() needs OVER (...)")]
    [InlineData("SELECT median(o) OVER (ORDER BY o) FROM t", "median() OVER (ORDER BY ...) is not supported")]
    [InlineData("SELECT lpad(s, 5, 'ab') FROM t", "lpad() pads with one character, not with 'ab'")]
    [InlineData("SELECT trim(s, label) FROM t NATURAL JOIN u", "Argument 2 of trim() must be text written as a literal")]
    [InlineData("SELECT date_trunc('century', DATE '2024-01-01')", "'CENTURY' is not a unit of date_trunc()")]
    [InlineData("SELECT date_part('era', DATE '2024-01-01')", "date_part() does not read ERA")]
    [InlineData("SELECT EXTRACT(JULIAN FROM DATE '2024-01-01')", "EXTRACT does not read JULIAN")]
    [InlineData("SELECT approx_count_distinct(*) FROM t", "approx_count_distinct(*) is not an aggregate; only count(*) is")]
    [InlineData("SELECT approx_count_distinct(k) OVER (ORDER BY o) FROM t", "approx_count_distinct(DISTINCT ...) OVER (ORDER BY ...) is not supported")]
    [InlineData("SELECT floor(s) FROM t", "floor() needs a number")]
    [InlineData("SELECT []", "An empty list has no item type")]
    [InlineData("SELECT x FROM t, UNNEST(o) u(x)", "UNNEST takes a list, not a value of type INTEGER")]
    [InlineData("SELECT x FROM arrays, UNNEST(a, s) u(x, y, z)", "UNNEST of several lists gives two columns")]
    [InlineData("SELECT x FROM arrays, UNNEST(a, s, d) WITH ORDINALITY u(x, y, z, n, m)", "UNNEST WITH ORDINALITY gives 4 columns")]
    [InlineData("SELECT x FROM arrays, UNNEST((SELECT a FROM arrays LIMIT 1)) u(x)", "UNNEST of a list made by a subquery is not supported")]
    [InlineData("SELECT id FROM arrays WHERE unnest(a) > 1", "UNNEST is not allowed in WHERE")]
    [InlineData("SELECT count(*) FROM arrays GROUP BY unnest(a)", "UNNEST is not allowed in GROUP BY")]
    [InlineData("SELECT unnest(a) AS x, count(*) FROM arrays GROUP BY x", "UNNEST is not allowed in GROUP BY")]
    [InlineData("SELECT count(*) FROM arrays GROUP BY a HAVING unnest(a) > 1", "UNNEST is not allowed in HAVING")]
    [InlineData("SELECT sum(unnest(a)) FROM arrays", "UNNEST is not allowed inside an aggregate")]
    [InlineData("SELECT sum(id) OVER (ORDER BY unnest(a)) FROM arrays", "UNNEST is not allowed inside a window function")]
    [InlineData("SELECT unnest(a) AS x FROM arrays QUALIFY x > 1", "UNNEST is not allowed in QUALIFY")]
    [InlineData("SELECT list_transform(a, x -> unnest([x])) FROM arrays", "UNNEST is not allowed for each item of a list")]
    [InlineData("SELECT unnest(unnest([[1], [2]]))", "UNNEST is not allowed inside another UNNEST")]
    [InlineData("SELECT unnest([[1], [2]], recursive := true)", "UNNEST takes lists, and no option recursive := ...")]
    [InlineData("SELECT unnest(a, s) FROM arrays", "UNNEST in SELECT takes one list")]
    [InlineData("SELECT unnest(o) FROM t", "UNNEST takes a list, not a value of type INTEGER")]
    [InlineData("SELECT unnest(k) FROM structs", "UNNEST takes a list, not a value of type STRUCT(x INTEGER, y INTEGER)")]
    [InlineData("SELECT unnest(m) FROM maps", "UNNEST takes a list, not a value of type MAP(VARCHAR, INTEGER)")]
    [InlineData("SELECT unnest(b) FROM (SELECT array_agg(o) AS b, g FROM t GROUP BY g) q GROUP BY g", "The column b must appear in GROUP BY")]
    [InlineData("SELECT x FROM arrays, UNNEST(a) WITH ORDINALITY u(x, i, j)", "UNNEST WITH ORDINALITY gives two columns")]
    [InlineData("SELECT list_zip(a, arrays.a) FROM arrays", "Two lists of list_zip() are named a")]
    [InlineData("SELECT list_zip(a, id) FROM arrays", "list_zip() takes lists, not INTEGER")]
    [InlineData("SELECT list_zip(a, NULL) FROM arrays", "list_zip() needs to know the type of each list's items")]
    [InlineData("SELECT list_zip(true)", "list_zip() takes one list at least")]
    [InlineData("SELECT {'a': 1}[2]", "The struct has 1 field(s), and none at place 2")]
    [InlineData("SELECT map_from_entries(a) FROM arrays", "map_from_entries() takes a list of structs of two fields, a key and its value, not INTEGER[]")]
    [InlineData("SELECT map_entries(a) FROM arrays", "map_entries() takes a map, not INTEGER[]")]
    [InlineData("SELECT min(m) FROM maps", "min() cannot order values of type MAP(VARCHAR, INTEGER)")]
    [InlineData("SELECT x FROM arrays, UNNEST(a) u(x, y)", "UNNEST gives one column")]
    [InlineData("SELECT x FROM arrays LEFT JOIN UNNEST(a) u(x) ON x > 1", "A LEFT JOIN with UNNEST takes the condition ON TRUE")]
    [InlineData("SELECT x FROM arrays RIGHT JOIN UNNEST(a) u(x) ON TRUE", "A RIGHT JOIN cannot take UNNEST")]
    [InlineData("SELECT x FROM arrays JOIN UNNEST(a) u(x) USING (x)", "UNNEST is not joined with USING")]
    [InlineData("SELECT [NULL, NULL]", "A list of NULLs has no item type")]
    [InlineData("SELECT [[1], ['a']]", "Cannot combine list items of INTEGER[] and VARCHAR[]")]
    [InlineData("SELECT [[], []]", "An empty list has no item type")]
    [InlineData("SELECT [1, []]", "Cannot combine list items of a list and INTEGER")]
    [InlineData("SELECT CAST([1, 2, 3] AS INTEGER[2])", "A list of 3 items is no INTEGER[2], whose lists have 2")]
    [InlineData("SELECT CAST([1] AS INTEGER[0])", "Lists of a fixed size have 1 item or more")]
    [InlineData("SELECT CAST([1] AS INTEGER[99999999999])", "Lists of 99999999999 items are too large")]
    [InlineData("SELECT [1, 'a']", "Cannot combine list items of INTEGER and VARCHAR")]
    [InlineData("SELECT a['x'] FROM arrays", "A list's subscript is a whole number, not a value of type VARCHAR")]
    [InlineData("SELECT a[1.5:2] FROM arrays", "A slice's bound is a whole number, not a value of type DECIMAL(2, 1)")]
    [InlineData("SELECT s[1:2] FROM t", "A slice reads a list's items; VARCHAR is no list")]
    [InlineData("SELECT a[-2:] FROM arrays", "A slice's bound counts the items from 1, and -2 names none: it does not count from the list's end")]
    [InlineData("SELECT a[1:-1] FROM arrays", "A slice's bound counts the items from 1, and -1 names none")]
    [InlineData("SELECT list_slice(a, -3, 2) FROM arrays", "A slice's bound counts the items from 1, and -3 names none")]
    [InlineData("SELECT o[1] FROM t", "A subscript or element_at() reads a map's value or a list's item; INTEGER is neither")]
    [InlineData("SELECT CAST(a AS VARCHAR) FROM arrays", "Cannot cast INTEGER[] to VARCHAR")]
    [InlineData("SELECT CAST([1] AS WIDGET[])", "Unknown type WIDGET")]
    [InlineData("SELECT list_contains(a, 'x') FROM arrays", "The list's items are INTEGER, not VARCHAR")]
    [InlineData("SELECT list_sort(o) FROM t", "Argument 1 of list_sort() is a list, not a value of type INTEGER")]
    [InlineData("SELECT len(s) FROM t", "len() takes a list, not VARCHAR")]
    [InlineData("SELECT list_transform(a, x -> z) FROM arrays", "Unknown column z")]
    [InlineData("SELECT list_transform(a, (x, n, k) -> x) FROM arrays", "list_transform() works out a value for each item, by its name and that of its number")]
    [InlineData("SELECT list_transform(a, 1) FROM arrays", "list_transform() takes a list and what is worked out for each item of it")]
    [InlineData("SELECT list_filter(a, x -> x + 1) FROM arrays", "list_filter() takes a condition, not")]
    [InlineData("SELECT list_filter(i, x -> x > 1) FROM arrays", "list_filter() takes a list, not")]
    [InlineData("SELECT list_transform(a, x -> sum(x)) FROM arrays", "Aggregate functions are not allowed for each item of a list")]
    [InlineData("SELECT list_transform(array_agg(o), x -> x + sum(x)) FROM t", "Aggregate functions are not allowed for each item of a list: sum() reads the item")]
    [InlineData("SELECT list_transform(array_agg(o), x -> x + k) FROM t", "The column k must appear in GROUP BY")]
    [InlineData("SELECT list_filter(a, v -> EXISTS (SELECT 1 FROM t WHERE t.o = v)) FROM arrays", "A subquery that reads the item (v) is not supported")]
    [InlineData("SELECT list_filter(a, x -> x IN (SELECT o FROM t)) FROM arrays", "A subquery that reads the item (x) is not supported")]
    [InlineData("SELECT len(x -> 1) FROM arrays", "A function of each item (x -> ...) is no value of its own")]
    [InlineData("SELECT id::UBIGINT / id FROM arrays", "UBIGINT / INTEGER: no integer type holds the values of both")]
    [InlineData("SELECT list_sum(s) FROM arrays", "list_sum() needs numbers, not VARCHAR")]
    [InlineData("SELECT min(a) FROM arrays", "min() cannot order values of type INTEGER[]")]
    [InlineData("SELECT array_agg(o) FILTER (WHERE o) FROM t", "A FILTER condition must be a condition, not a value of type INTEGER")]
    [InlineData("SELECT array_agg(DISTINCT o ORDER BY k) FROM t", "array_agg(DISTINCT ...) is ordered by its argument alone")]
    [InlineData("SELECT string_agg(DISTINCT s, ',' ORDER BY s, o) FROM t", "string_agg(DISTINCT ...) is ordered by its argument alone")]
    [InlineData("SELECT upper(s ORDER BY s) FROM t", "ORDER BY inside the parentheses is for aggregates, not upper()")]
    [InlineData("SELECT sum(o ORDER BY k) OVER (PARTITION BY g ORDER BY o) FROM t", "ORDER BY inside sum() is not supported beside an order of its window")]
    [InlineData("SELECT any_value(DISTINCT o ORDER BY k) FROM t", "any_value(DISTINCT ...) with ORDER BY is not supported")]
    [InlineData("SELECT arg_min(s, k) OVER (PARTITION BY g ORDER BY o) FROM t", "arg_min() over the rows up to each row, or over a frame, is not supported")]
    [InlineData("SELECT arg_min(o) FROM t", "arg_min() takes two arguments (a value and the key to choose its row by), not 1")]
    [InlineData("SELECT max_by(DISTINCT o, k) FROM t", "max_by(DISTINCT ...) is not supported")]
    [InlineData("SELECT array_agg(o ORDER BY sum(k)) FROM t", "Aggregate functions are not allowed inside another aggregate")]
    [InlineData("SELECT list(o) OVER (PARTITION BY g ORDER BY k) FROM t", "list() over the rows up to each row, or over a frame, is not supported")]
    [InlineData("SELECT array_agg(NULL) FROM t", "array_agg() of NULL has no item type")]
    [InlineData("SELECT a || s FROM arrays", "Cannot concatenate INTEGER[] and VARCHAR[]")]
    [InlineData("SELECT a || 1 FROM arrays", "Cannot concatenate INTEGER[] and INTEGER")]
    [InlineData("SELECT list_concat(a) FROM arrays", "list_concat() takes two lists or more")]
    [InlineData("SELECT string_agg(o, ',') FROM t", "string_agg() joins texts, not values of type INTEGER")]
    [InlineData("SELECT string_agg(s, s) FROM t", "The separator of string_agg() must be text written as a literal")]
    [InlineData("SELECT string_agg(s, ',') OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t", "string_agg() over the rows up to each row, or over a frame, is not supported")]
    [InlineData("SELECT array_to_string(a, ',') FROM arrays", "array_to_string() joins a list of texts, not INTEGER[]")]
    [InlineData("SELECT strpos(o, 'a') FROM t", "Argument 1 of strpos() is text, not a value of type INTEGER")]
    [InlineData("SELECT s.zz FROM structs", "The struct has no field zz")]
    [InlineData("SELECT s['A'] FROM structs", "The struct has no field A")]
    [InlineData("SELECT s.\"b\" FROM structs", "The struct has no field b")]
    [InlineData("SELECT x.s.n.e FROM structs x", "The struct has no field e")]
    [InlineData("SELECT o.x FROM t", "o is no table of this query and no struct, but a column of type INTEGER: it has no x")]
    [InlineData("SELECT zz.x FROM t", "No table or alias named zz in this query")]
    [InlineData("SELECT t.zz FROM t", "Unknown column t.zz")]
    [InlineData("SELECT (id + 1).a FROM structs", "A field is read of a struct, and a value of type INTEGER has no a")]
    [InlineData("SELECT s[id] FROM structs", "A struct's field is read by its name")]
    [InlineData("SELECT id.* FROM structs", "id.* reads the fields of a struct, and id is INTEGER")]
    [InlineData("SELECT q.a FROM (SELECT 1 AS q, {'b': 1} AS a) x", "q is no table of this query and no struct")]
    [InlineData("SELECT {'a': 1, 'A': 2}", "The struct has two fields named A")]
    [InlineData("SELECT {}", "A struct has one field or more")]
    [InlineData("SELECT struct_pack(1)", "Expected a field's name and ':='")]
    [InlineData("SELECT struct_insert(k, X := 1) FROM structs", "The struct has a field X already")]
    [InlineData("SELECT struct_insert(id, x := 1) FROM structs", "struct_insert() takes a struct, not INTEGER")]
    [InlineData("SELECT CAST(k AS STRUCT(a INTEGER, A INTEGER)) FROM structs", "The struct has two fields named A")]
    [InlineData("SELECT CAST(k AS STRUCT(a INTEGER)) FROM structs", "A cast pairs the fields of two structs by name, and these have none in common: x, y and a")]
    [InlineData("SELECT CAST({'x': 1} AS STRUCT(a INTEGER))", "A cast pairs the fields of two structs by name, and these have none in common: x and a")]
    [InlineData("SELECT CAST(k AS VARCHAR) FROM structs", "Cannot cast STRUCT(x INTEGER, y INTEGER) to VARCHAR: a struct casts only to a struct")]
    [InlineData("SELECT CAST(id AS STRUCT(x INTEGER)) FROM structs", "Cannot cast INTEGER to STRUCT(x INTEGER)")]
    [InlineData("SELECT CAST(k AS STRUCT(x WIDGET)) FROM structs", "Unknown type WIDGET")]
    [InlineData("SELECT k = {'y': 1, 'x': 1} FROM structs", "Cannot compare STRUCT(x INTEGER, y INTEGER) and STRUCT(y INTEGER, x INTEGER)")]
    [InlineData("SELECT [k, {'x': 1}] FROM structs", "Cannot combine list items of STRUCT(x INTEGER, y INTEGER) and STRUCT(x INTEGER)")]
    [InlineData("SELECT k = {'x': 1, 'y': 'a'} FROM structs", "Cannot compare STRUCT(x INTEGER, y INTEGER) and STRUCT(x INTEGER, y VARCHAR)")]
    [InlineData("SELECT k FROM structs UNION SELECT {'x': 1, 'z': 1}", "Column k is STRUCT(x INTEGER, y INTEGER) on one side and STRUCT(x INTEGER, z INTEGER) on the other")]
    [InlineData("SELECT k < k FROM structs", "A comparison by <, <=, > or >= cannot order values of type STRUCT(x INTEGER, y INTEGER)")]
    [InlineData("SELECT k BETWEEN k AND k FROM structs", "BETWEEN cannot order values of type")]
    [InlineData("SELECT greatest(k, k) FROM structs", "greatest() cannot order values of type")]
    [InlineData("SELECT k > ALL (SELECT k FROM structs) FROM structs", "A comparison with ALL cannot order values of type")]
    [InlineData("SELECT max(k) FROM structs", "max() cannot order values of type STRUCT(x INTEGER, y INTEGER)")]
    [InlineData("SELECT list_sort(items) FROM structs", "list_sort() cannot order values of type STRUCT(name VARCHAR")]
    [InlineData("SELECT s.a FROM structs GROUP BY s.b", "The column s.a must appear in GROUP BY")]
    public void Refuses_by_name(string sql, string message)
    {
        var refusal = Assert.Throws<SqlException>(() => TpcdsSqlResultTests.Run(SqlEndToEndTests.Data.Value.Catalog, sql));
        Assert.StartsWith(message, refusal.Message);
    }
}
