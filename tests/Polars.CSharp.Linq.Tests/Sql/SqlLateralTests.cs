#nullable enable
using Kaminari.Samidare.Sql;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// LATERAL queries, and CROSS APPLY / OUTER APPLY, over the tables of SqlEndToEndTests: DuckDB's rows (it reads the word
/// LATERAL alone), and what is refused.
/// </summary>
[Trait("Category", "Sql")]
[Collection(SqlTables.Collection)]
public class SqlLateralTests
{
    [Theory]
    // The first rows of each row: by a key, a range, both, the row alone, nothing.
    [InlineData("SELECT t.g, t.o, v.o, v.s FROM t CROSS JOIN LATERAL (SELECT a.o, a.s FROM t a WHERE a.g = t.g ORDER BY a.o DESC LIMIT 2) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.* FROM t, LATERAL (SELECT a.g AS h, a.o AS p FROM t a WHERE a.g <= t.g ORDER BY a.g DESC, a.o LIMIT 2) v ORDER BY 1, 2, 3, 4")]
    [InlineData("SELECT t.g, t.o, v.p FROM t, LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g AND a.o >= t.o ORDER BY a.o LIMIT 1 OFFSET 1) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.k FROM t, LATERAL (SELECT u.k, u.label FROM u WHERE t.o > 1 ORDER BY u.label LIMIT 2) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.label FROM t, LATERAL (SELECT u.label FROM u ORDER BY u.label LIMIT 2) v ORDER BY 1, 2, 3")]
    // LEFT JOIN: a row without any stays, once; the condition chooses among the query's rows, whatever it reads.
    [InlineData("SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.label FROM u WHERE u.k = t.k ORDER BY u.label LIMIT 1) v ON TRUE ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.k, u.label FROM u WHERE u.k >= t.k ORDER BY u.label LIMIT 2) v ON v.k = t.o ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.k, u.label FROM u) v ON v.k = t.k AND v.label <> 'deux' ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.label FROM u WHERE u.k = t.k) v ON TRUE WHERE v.label IS NULL ORDER BY 1, 2")]
    [InlineData("SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.label FROM u WHERE u.k = t.k) v ON TRUE WHERE t.g = 1 AND (v.label IS NULL OR v.label <> 'two') ORDER BY 1, 2, 3")]
    // A column of the row among the query's own, null with them where the query gives no row.
    [InlineData("SELECT t.g, t.o, t.k, v.k, v.o, v.label FROM t LEFT JOIN LATERAL (SELECT t.k, t.o, u.label FROM u WHERE u.k = t.k) v ON TRUE ORDER BY 1, 2, 6")]
    [InlineData("SELECT t.g, t.o, v.* FROM t LEFT JOIN LATERAL (SELECT t.g, t.o AS p, u.label FROM u WHERE u.k > t.k) v ON TRUE ORDER BY 1, 2, 5")]
    // An inner join's condition.
    [InlineData("SELECT t.g, t.o, v.o FROM t JOIN LATERAL (SELECT a.o, a.k FROM t a WHERE a.g = t.g ORDER BY a.o LIMIT 2) v ON v.k = t.k ORDER BY 1, 2, 3")]
    // An aggregate gives each row one row; groupings, DISTINCT, set operations, windows.
    [InlineData("SELECT t.g, t.o, v.n, v.m FROM t, LATERAL (SELECT count(*) AS n, max(u.label) AS m FROM u WHERE u.k = t.k) v ORDER BY 1, 2")]
    [InlineData("SELECT t.g, t.o, v.n, v.m FROM t, LATERAL (SELECT count(*) AS n, sum(u.k * t.o) AS m FROM u WHERE u.k <= t.o) v ORDER BY 1, 2")]
    [InlineData("SELECT t.g, t.o, v.k, v.n FROM t, LATERAL (SELECT u.k, count(*) AS n FROM u WHERE u.k <= t.o GROUP BY u.k) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.k FROM t, LATERAL (SELECT DISTINCT u.k FROM u WHERE u.k <> t.o) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.x FROM t, LATERAL (SELECT u.k AS x FROM u WHERE u.k = t.k UNION ALL SELECT a.o FROM t a WHERE a.g = t.g) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.r, v.label FROM t, LATERAL (SELECT u.label, row_number() OVER (ORDER BY u.label) AS r FROM u WHERE u.k <= t.o) v ORDER BY 1, 2, 3")]
    // Values of the row alone, without a FROM of its own.
    [InlineData("SELECT t.g, t.o, v.x, w.y FROM t, LATERAL (SELECT t.g * 10 + t.o AS x) v, LATERAL (SELECT v.x + 1 AS y) w ORDER BY 1, 2")]
    // One after another, reading any of the items before; one in another; after joins of every kind.
    [InlineData("SELECT t.g, t.o, v.p, w.label FROM t, LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g ORDER BY a.o DESC LIMIT 2) v, LATERAL (SELECT u.label FROM u WHERE u.k = v.p AND u.k >= t.o ORDER BY u.label LIMIT 1) w ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.p, v.label FROM t, LATERAL (SELECT a.o AS p, w.label FROM t a, LATERAL (SELECT u.label FROM u WHERE u.k = a.o AND u.k <> t.o ORDER BY u.label LIMIT 1) w WHERE a.g = t.g) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, u.label, v.p FROM t JOIN u ON t.k = u.k CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.k = u.k AND a.g >= t.g ORDER BY a.o LIMIT 1) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, u.label, v.p FROM t LEFT JOIN u ON t.k = u.k LEFT JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.k = u.k AND a.g >= t.g ORDER BY a.o LIMIT 1) v ON TRUE ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, u.label, v.p FROM t JOIN u USING (k) CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g ORDER BY a.o LIMIT 1) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.p, u.label FROM t CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g ORDER BY a.o LIMIT 2) v JOIN u ON u.k = v.p ORDER BY 1, 2, 3, 4")]
    [InlineData("SELECT t.g, t.o, v.p, u.label FROM t CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g ORDER BY a.o LIMIT 2) v LEFT JOIN u ON u.k = v.p ORDER BY 1, 2, 3, 4")]
    [InlineData("SELECT t.g, t.o, v.p, u.label FROM t, u CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.g = u.k AND a.o >= t.o) v ORDER BY 1, 2, 3, 4")]
    [InlineData("SELECT t.g, t.o, u.label, v.p, w.label FROM t, u CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.g = u.k AND a.o >= t.o) v LEFT JOIN u w ON w.k = v.p ORDER BY 1, 2, 3, 4, 5")]
    [InlineData("SELECT t.g, t.o, v.k, u.label FROM (SELECT g, o FROM t) t CROSS JOIN LATERAL (SELECT a.k FROM t a WHERE a.g = t.g ORDER BY a.o LIMIT 2) v JOIN u USING (k) ORDER BY 1, 2, 4")]
    [InlineData("SELECT t.g, t.o, v.p, u.label FROM u, t, LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g ORDER BY a.o LIMIT 1) v WHERE u.k = t.k AND t.o < 4 AND v.p <> u.k ORDER BY 1, 2, 4")]
    // Subqueries inside, and a LATERAL query inside a subquery; common table expressions; a derived table inside.
    [InlineData("SELECT t.g, t.o, v.p FROM t, LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g AND EXISTS (SELECT 1 FROM u WHERE u.k = a.o AND u.k <> t.o)) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o FROM t WHERE EXISTS (SELECT 1 FROM t a, LATERAL (SELECT u.k FROM u WHERE u.k <= a.o ORDER BY u.k DESC LIMIT 1) v WHERE a.g = t.g AND v.k = t.o) ORDER BY 1, 2")]
    [InlineData("SELECT t.g, t.o, (SELECT sum(v.k) FROM t a, LATERAL (SELECT u.k FROM u WHERE u.k <= a.o AND u.k >= t.g ORDER BY u.k DESC LIMIT 1) v WHERE a.g = t.g) AS n FROM t ORDER BY 1, 2")]
    [InlineData("WITH c AS (SELECT g, max(o) AS m FROM t GROUP BY g) SELECT c.g, v.s FROM c, LATERAL (SELECT t.s FROM t WHERE t.g = c.g AND t.o = c.m) v ORDER BY 1")]
    [InlineData("WITH c AS (SELECT * FROM u WHERE k IS NOT NULL) SELECT t.g, t.o, v.label FROM t, LATERAL (SELECT c.label FROM c WHERE c.k = t.k ORDER BY 1 LIMIT 1) v WHERE EXISTS (SELECT 1 FROM c WHERE c.k = t.g) ORDER BY 1, 2")]
    [InlineData("SELECT t.g, t.o, v.n FROM t, LATERAL (SELECT sum(b.o) AS n FROM (SELECT a.o FROM t a WHERE a.g >= t.g ORDER BY a.g, a.o LIMIT 3) b) v ORDER BY 1, 2")]
    // Grouped afterwards; columns named by the alias.
    [InlineData("SELECT t.g, sum(v.p) AS n FROM t, LATERAL (SELECT a.o FROM t a WHERE a.g = t.g ORDER BY a.o DESC LIMIT 2) v(p) GROUP BY t.g ORDER BY 1")]
    public void Gives_DuckDBs_rows(string sql) => Same(sql, sql);

    /// DuckDB takes only comparisons of the two sides as the condition of a LEFT JOIN LATERAL: there it is in the query.
    [Theory]
    [InlineData("t.o > 2")]
    [InlineData("v.label > 'two' OR t.o = 3")]
    [InlineData("v.label <> 'two' AND EXISTS (SELECT 1 FROM t b WHERE b.o = v.k AND b.g = t.g AND b.k <> t.o)")]
    public void Any_condition_of_a_left_join_chooses_among_the_querys_rows(string condition) => Same(
        $"SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.k, u.label FROM u WHERE u.k <= t.k) v ON {condition} ORDER BY 1, 2, 3",
        $"SELECT t.g, t.o, w.label FROM t LEFT JOIN LATERAL (SELECT v.label FROM (SELECT u.k, u.label FROM u WHERE u.k <= t.k) v WHERE {condition}) w ON TRUE ORDER BY 1, 2, 3");

    [Theory]
    [InlineData("SELECT t.g, t.o, v.o FROM t CROSS APPLY (SELECT a.o FROM t a WHERE a.g = t.g ORDER BY a.o DESC LIMIT 2) v ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, v.o FROM t CROSS JOIN LATERAL (SELECT a.o FROM t a WHERE a.g = t.g ORDER BY a.o DESC LIMIT 2) v ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, t.o, v.label FROM t outer apply (SELECT u.label FROM u WHERE u.k = t.k ORDER BY u.label LIMIT 1) AS v ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, v.label FROM t LEFT JOIN LATERAL (SELECT u.label FROM u WHERE u.k = t.k ORDER BY u.label LIMIT 1) v ON TRUE ORDER BY 1, 2, 3")]
    [InlineData("SELECT t.g, v.p, w.label FROM t CROSS APPLY (SELECT a.o AS p FROM t a WHERE a.g = t.g) v OUTER APPLY (SELECT u.label FROM u WHERE u.k = v.p AND u.k = t.k) w WHERE t.o = 1 ORDER BY 1, 2, 3",
        "SELECT t.g, v.p, w.label FROM t CROSS JOIN LATERAL (SELECT a.o AS p FROM t a WHERE a.g = t.g) v LEFT JOIN LATERAL (SELECT u.label FROM u WHERE u.k = v.p AND u.k = t.k) w ON TRUE WHERE t.o = 1 ORDER BY 1, 2, 3")]
    // The word is a name elsewhere.
    [InlineData("SELECT apply.g FROM t apply CROSS JOIN u ORDER BY 1", "SELECT a.g FROM t a CROSS JOIN u ORDER BY 1")]
    public void Apply_is_a_lateral_join(string sql, string lateral) => Same(sql, lateral);

    /// A query in FROM sees the items to its left only under LATERAL or APPLY (DuckDB takes it without the word).
    [Theory]
    [InlineData("SELECT * FROM t, (SELECT a.o FROM t a WHERE a.g = t.g) v", "takes the word LATERAL", "CROSS APPLY")]
    [InlineData("SELECT * FROM t CROSS JOIN (SELECT a.o FROM t a WHERE a.g = t.g) v", "takes the word LATERAL")]
    [InlineData("SELECT * FROM t JOIN (SELECT u.label FROM u WHERE u.k = t.k ORDER BY 1 LIMIT 1) v ON TRUE", "takes the word LATERAL")]
    [InlineData("SELECT * FROM t LEFT JOIN (SELECT u.label FROM u WHERE u.k = t.k ORDER BY 1 LIMIT 1) v ON TRUE", "takes the word LATERAL")]
    [InlineData("SELECT * FROM t, (SELECT a.o FROM t a WHERE a.g = missing) v", "Unknown column missing")]
    [InlineData("SELECT * FROM LATERAL (SELECT u.k FROM u WHERE u.k = t.k) v, t", "No table or alias named t")]
    [InlineData("SELECT * FROM t RIGHT JOIN LATERAL (SELECT u.k FROM u WHERE u.k = t.k) v ON TRUE", "A RIGHT JOIN cannot take a LATERAL query")]
    [InlineData("SELECT * FROM t FULL JOIN LATERAL (SELECT u.k FROM u WHERE u.k = t.k) v ON t.k = v.k", "A FULL JOIN cannot take a LATERAL query")]
    [InlineData("SELECT * FROM t JOIN LATERAL (SELECT u.k FROM u WHERE u.k = t.k) v USING (k)", "not joined with USING")]
    [InlineData("SELECT * FROM t CROSS APPLY u", "a query in parentheses")]
    [InlineData("SELECT * FROM t, LATERAL u", "a query in parentheses")]
    public void Refused(string sql, params string[] reasons)
    {
        string message = Assert.Throws<SqlException>(() => TpcdsSqlResultTests.Run(SqlEndToEndTests.Data.Value.Catalog, sql)).Message;
        Assert.All(reasons, reason => Assert.Contains(reason, message));
    }

    private static void Same(string sql, string duckDb)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = TpcdsSqlResultTests.DuckDbRows(dir, duckDb);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = TpcdsSqlResultTests.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }
}
