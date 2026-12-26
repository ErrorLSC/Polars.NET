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
    const string Texts = "(VALUES ('  héllo wörld  '), ('xxabcxx'), (''), (NULL), ('a b a b')) w(s)";

    [Theory]
    // x::type is CAST(x AS type): it binds tighter than a sign and than arithmetic, and takes type parameters.
    [InlineData("SELECT v, v::INTEGER AS a, v::DECIMAL(7,3) AS b, -v::INTEGER AS c, (v + 0.5)::BIGINT AS d, v::DOUBLE / 2 AS e, '2024-02-29'::DATE AS f, v::INTEGER::VARCHAR || 'x' AS g FROM (VALUES (1.4), (2.5), (-2.5), (NULL)) w(v) ORDER BY v")]
    [InlineData("SELECT g, o, k::BIGINT + 1 AS a, MAP {'a': o}['a']::BIGINT AS b FROM t WHERE k::DOUBLE > 1.5 ORDER BY g, o")]
    // TRIM([BOTH | LEADING | TRAILING] [characters] FROM x) and POSITION(text IN x).
    [InlineData($"SELECT s, TRIM(s) AS a, TRIM(BOTH FROM s) AS b, TRIM(LEADING 'x' FROM s) AS c, TRIM(TRAILING 'x' FROM s) AS d, TRIM('x' FROM s) AS e, TRIM(BOTH 'x ' FROM s) AS f, POSITION('b' IN s) AS g, POSITION('ö' IN s) AS h, POSITION('b' IN s) + 1 AS i FROM {Texts} ORDER BY s")]
    // FILTER (WHERE ...): the rows an aggregate reads; none: a count of 0, the others null. Over groups, a table, windows.
    [InlineData("SELECT g, count(*) FILTER (WHERE k IS NOT NULL) AS a, sum(d) FILTER (WHERE o > 1) AS b, count(DISTINCT k) FILTER (WHERE o < 3) AS c, avg(x) FILTER (WHERE x < 3) AS e, max(s) FILTER (WHERE o > 5) AS f, count(k) FILTER (WHERE o > 5) AS h, min(d) FILTER (WHERE k IS NULL) AS i, count(*) AS j FROM t GROUP BY g ORDER BY g")]
    [InlineData("SELECT count(*) FILTER (WHERE g = 2) AS a, sum(o) FILTER (WHERE g = 9) AS b, count(*) FILTER (WHERE g = 9) AS c, median(o) FILTER (WHERE g < 3) AS d, bool_or(k > 2) FILTER (WHERE g = 3) AS e FROM t")]
    [InlineData("SELECT g, o, sum(o) FILTER (WHERE k IS NOT NULL) OVER (PARTITION BY g) AS a, count(*) FILTER (WHERE o > 1) OVER (ORDER BY g, o) AS b FROM t ORDER BY g, o")]
    // The WINDOW clause: a window named as it is, built on with an order or a frame, one over another; in ORDER BY.
    [InlineData("SELECT g, o, sum(o) OVER w AS a, rank() OVER (w ORDER BY o DESC) AS b, max(d) OVER (w ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c, count(*) OVER w2 AS e, row_number() OVER w3 AS f FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY o), w3 AS (ORDER BY g DESC, o) ORDER BY g, o")]
    [InlineData("SELECT g, o FROM t WINDOW W AS (ORDER BY g DESC, o DESC) ORDER BY row_number() OVER w")]
    // QUALIFY: the rows the window functions pick, by a window written there or a SELECT item's name; over groups;
    // before DISTINCT; with a named window.
    [InlineData("SELECT g, o, s FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY o DESC) = 1 ORDER BY g")]
    [InlineData("SELECT g, o, rank() OVER (PARTITION BY g ORDER BY o) AS r FROM t QUALIFY r <= 2 AND k IS NOT NULL ORDER BY g, o")]
    [InlineData("SELECT g, sum(o) AS total FROM t GROUP BY g QUALIFY rank() OVER (ORDER BY sum(o) DESC) <= 2 ORDER BY g")]
    [InlineData("SELECT DISTINCT g FROM t QUALIFY count(*) OVER (PARTITION BY g) > 1 ORDER BY g")]
    [InlineData("SELECT g, o FROM t WINDOW w AS (PARTITION BY g ORDER BY o) QUALIFY lag(o) OVER w IS NULL OR lead(k) OVER w IS NULL ORDER BY g, o")]
    [InlineData("SELECT g, o FROM t WHERE o < 3 QUALIFY max(o) OVER (PARTITION BY g) = o ORDER BY g LIMIT 2")]
    // A column of the FROM comes before a SELECT item of its name; an aggregate only QUALIFY has makes the query one.
    [InlineData("SELECT o AS g, rank() OVER (ORDER BY o) AS r FROM t QUALIFY g = 1 ORDER BY 1, 2")]
    [InlineData("SELECT 1 AS one FROM t QUALIFY rank() OVER (ORDER BY sum(o)) = 1")]
    // NATURAL joins: USING the columns both sides name (null keys match nothing), in every kind of join.
    [InlineData("SELECT * FROM t NATURAL JOIN u ORDER BY g, o, label")]
    [InlineData("SELECT g, o, k, label FROM t NATURAL LEFT JOIN u ORDER BY g, o, label")]
    [InlineData("SELECT k, label, g, o FROM t NATURAL RIGHT OUTER JOIN u ORDER BY label, g, o")]
    [InlineData("SELECT k, label, g, o FROM t NATURAL FULL JOIN u ORDER BY label, g, o")]
    [InlineData("SELECT * FROM (SELECT g, o, k FROM t) a NATURAL INNER JOIN (SELECT g, o, s FROM t) b ORDER BY g, o")]
    // WITHIN GROUP: ISO's spelling of the quantiles.
    [InlineData("SELECT g, percentile_cont(0.5) WITHIN GROUP (ORDER BY o) AS a, percentile_disc(0.3) WITHIN GROUP (ORDER BY d) AS b, percentile_cont(0.25) WITHIN GROUP (ORDER BY d ASC) AS c FROM t GROUP BY g ORDER BY g")]
    public void Gives_DuckDBs_rows(string sql)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = TpcdsSqlResultTests.DuckDbRows(dir, sql);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = TpcdsSqlResultTests.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    /// A frame on a window built on another: the window written out. (DuckDB 1.5 loses the first window's partition
    /// there, so its rows for the written-out window are the expected ones.)
    [Fact]
    public void A_frame_on_a_window_built_on_another()
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = TpcdsSqlResultTests.DuckDbRows(dir, "SELECT g, o, sum(o) OVER (PARTITION BY g ORDER BY o ROWS UNBOUNDED PRECEDING) AS h FROM t ORDER BY g, o");
        var actual = TpcdsSqlResultTests.Run(catalog, "SELECT g, o, sum(o) OVER (w2 ROWS UNBOUNDED PRECEDING) AS h FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY o) ORDER BY g, o");
        Assert.Null(TpcdsSqlResultTests.Difference(expected, actual));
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
    [InlineData("SELECT quantile_disc(CAST(o AS BIGINT), 0.5) FROM t", "quantile_disc() of a BIGINT is not supported")]
    [InlineData("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY CAST(d AS DECIMAL(18, 2))) FROM t", "quantile_disc() of a DECIMAL(18, 2) is not supported")]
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
    [InlineData("SELECT date_part('epoch', DATE '2024-01-01')", "date_part() does not read EPOCH")]
    [InlineData("SELECT EXTRACT(WEEK FROM DATE '2024-01-01')", "EXTRACT does not read WEEK")]
    [InlineData("SELECT floor(s) FROM t", "floor() needs a number")]
    [InlineData("SELECT strpos(o, 'a') FROM t", "Argument 1 of strpos() is text, not a value of type INTEGER")]
    public void Refuses_by_name(string sql, string message)
    {
        var refusal = Assert.Throws<SqlException>(() => TpcdsSqlResultTests.Run(SqlEndToEndTests.Data.Value.Catalog, sql));
        Assert.StartsWith(message, refusal.Message);
    }
}
