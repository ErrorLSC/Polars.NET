using System.Diagnostics;
using Polars.CSharp.Linq.Tests.Sql;

namespace Inazuma.Tests;

/// <summary>Texts whose plans have any number of ways to one subplan, or thousands of parts: they are planned in time that grows with the text, not with the ways.</summary>
public sealed class DearTextTests(SqlFunctionTests.SqlData tables) : IClassFixture<SqlFunctionTests.SqlData>
{
    // Each reads the one before twice, and gives the rows it gives, however many there are.
    [Theory]
    [InlineData("a join", "SELECT a.n, a.v FROM {0} a JOIN {0} b ON a.n = b.n")]
    [InlineData("a filter apart", "SELECT a.n, a.v FROM {0} a WHERE a.v > 1 UNION ALL SELECT b.n, b.v FROM {0} b WHERE b.v <= 1")]
    [InlineData("a union", "SELECT n, v FROM {0} WHERE n < 90 UNION SELECT n, v FROM {0}")]
    [InlineData("a grouping", "SELECT a.n, max(a.v) AS v FROM {0} a LEFT JOIN {0} b ON a.n = b.n AND b.v > 1 GROUP BY a.n")]
    [InlineData("distinct values", "SELECT a.n, max(a.v) * count(DISTINCT b.v) AS v FROM {0} a FULL JOIN {0} b ON a.n = b.n GROUP BY a.n")]
    [InlineData("a rollup", "SELECT n, v FROM (SELECT a.n, max(a.v) AS v FROM {0} a JOIN {0} b ON a.n = b.n GROUP BY ROLLUP (a.n)) q WHERE n IS NOT NULL")]
    [InlineData("a window", "SELECT a.n, a.v * row_number() OVER (PARTITION BY a.n ORDER BY b.v) AS v FROM {0} a JOIN {0} b ON a.n = b.n ORDER BY a.n")]
    [InlineData("subqueries", "SELECT n, v FROM {0} WHERE n <= (SELECT max(n) FROM {0}) AND n IN (SELECT n FROM {0})")]
    [InlineData("correlated ones", "SELECT a.n, (SELECT max(b.v) FROM {0} b WHERE b.n = a.n) AS v FROM {0} a WHERE EXISTS (SELECT 1 FROM {0} d WHERE d.n >= a.n)")]
    [InlineData("LATERAL", "SELECT a.n, l.v FROM {0} a, LATERAL (SELECT b.v FROM {0} b WHERE b.n = a.n ORDER BY b.v LIMIT 1) l")]
    [InlineData("a branch chosen by a literal", "SELECT n, v FROM (SELECT x.n, x.v, 'a' AS s FROM {0} x UNION ALL SELECT y.n, y.v, 'b' FROM {0} y) q WHERE s = 'a'")]
    public void EachReadingTheOneBeforeTwice(string what, string step)
    {
        string Text(int depth) => "WITH c0(n, v) AS (SELECT x, x % 7 FROM range(100) r(x))"
            + string.Concat(Enumerable.Range(0, depth).Select(i => $", c{i + 1} AS ({step.Replace("{0}", $"c{i}")})")) + $" SELECT n, v FROM c{depth} ORDER BY n, v";
        List<object?[]> expected = SqlOracle.DuckDbRows(tables.Directory, Text(2));
        Assert.Equal(100, expected.Count);
        Assert.Null(SqlOracle.Difference(expected, RecursiveQueryTests.Rows(tables.Catalog, Text(2), 1)));
        // (2^40 ways; of a second alone, a Debug build among all the other tests took up to 11 for the correlated ones.)
        Soon(30, () => Assert.True(SqlOracle.Difference(expected, RecursiveQueryTests.Rows(tables.Catalog, Text(40), 2)) is null, what));
    }

    /// <summary>What a text of thousands of parts takes to plan and run: four times as many took seconds each, sixteen times as long.</summary>
    [Theory]
    [InlineData("UNION ALL", 2000)]
    [InlineData("EXCEPT", 400)]
    [InlineData("AND", 2000)]
    [InlineData("CASE", 1000)]
    [InlineData("JOIN", 160)]
    [InlineData("FROM", 60)]
    public void ThousandsOfParts(string of, int count)
    {
        string Repeated(Func<int, string> part) => DearTextTests.Repeated(count, part);
        var (sql, first, rows) = of switch
        {
            "UNION ALL" => ($"SELECT * FROM (SELECT 0 AS n{Repeated(static i => $" UNION ALL SELECT {i + 1}")}) q ORDER BY n", 0, count + 1),
            "EXCEPT" => ($"SELECT 1 AS n{Repeated(static i => $" EXCEPT SELECT {i + 2}")}", 1, 1),
            "AND" => ($"SELECT n FROM (VALUES (1), (2), (13)) v(n) WHERE n > 0{Repeated(static i => $" AND n <> {i + 10}")} ORDER BY n", 1, 2),
            "CASE" => ($"SELECT CASE{Repeated(static i => $" WHEN n = {i} THEN {i + 1}")} END AS c FROM (VALUES (800), (1)) v(n) ORDER BY n", 2, 2),
            // (Each query names the 200 columns of the one within.)
            "FROM" => ($"{Repeated(static _ => $"SELECT n{DearTextTests.Repeated(200, static i => $", c{i}")} FROM (")}SELECT 5 AS n{DearTextTests.Repeated(200, static i => $", {i} AS c{i}")}{Repeated(static i => $") q{i} WHERE c{i} = {i}")}", 5, 1),
            _ => ($"WITH t(k) AS (VALUES (1), (3)) SELECT t0.k FROM t t0{Repeated(static i => $" JOIN t t{i + 1} ON t{i}.k = t{i + 1}.k")} ORDER BY 1", 1, 2),
        };
        // (Of a second or two; a Debug build among all the other tests took up to 9 for the CASE.)
        Soon(20, () =>
        {
            List<object?[]> found = RecursiveQueryTests.Rows(tables.Catalog, sql, 2);
            Assert.Equal(rows, found.Count);
            Assert.Equal(first, Convert.ToInt32(found[0][0]));
        });
    }

    /// <summary>Of many columns a name is looked for in an index: it finds what it finds among few.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(40)]
    public void ManyColumns_GoByTheSameNamesAsFew(int more)
    {
        string rows = $"(SELECT 1 AS \"Ab\", 2 AS \"aB\", 3 AS shop_id, 4 AS Total{Repeated(more, static i => $", {i} AS c{i}")}) q";
        Assert.Equal([2, 3, 3, 4], RecursiveQueryTests.Rows(tables.Catalog, $"SELECT \"aB\", SHOP_ID, q.ShopId, total FROM {rows}", 1)[0].Select(Convert.ToInt32));
        Assert.Contains("ambiguous", Failure("ab"));
        Assert.Contains("Did you mean Total?", Failure("totl"));
        Assert.Contains("Unknown column", Failure("\"total\""));

        string Failure(string name) => Assert.ThrowsAny<Exception>(() => RecursiveQueryTests.Rows(tables.Catalog, $"SELECT {name} FROM {rows}", 1)).Message;
    }

    /// <summary>
    /// What lies deep in one another is planned on a stack of its own, and run with little of the caller's, whose thread may have a small one: neither is refused for it, nor ends the process.
    /// </summary>
    [Theory]
    [InlineData("sums", 1500, 4)]
    [InlineData("sums in a condition", 1500, 1)]
    [InlineData("conditions", 1500, 1)]
    [InlineData("queries", 1200, 1201)]
    [InlineData("groupings in order", 100, 7)]
    [InlineData("merges", 100, 0)]
    [InlineData("limits", 100, 100)]
    [InlineData("lists", 200, 200)]
    [InlineData("unions", 200, 7)]
    [InlineData("joins", 150, 3)]
    public void WhatLiesDeep_IsRunOnASmallStack(string what, int depth, long first)
    {
        string Repeated(Func<int, string> part) => DearTextTests.Repeated(depth, part);
        string sql = what switch
        {
            "sums" => $"SELECT n{Repeated(static i => i % 2 == 0 ? " + 2" : " - 2")} AS n FROM (VALUES (4)) v(n)",
            "sums in a condition" => $"SELECT n FROM (VALUES (1)) v(n) WHERE n{Repeated(static _ => " + 1")} = {depth + 1}",
            "conditions" => $"SELECT n FROM (VALUES (1)) v(n) WHERE n = 7{Repeated(static i => $" OR n + {i} = {i + 1}")}",
            "queries" => $"WITH c0(n) AS (SELECT 1){Repeated(static i => $", c{i + 1} AS (SELECT n + 1 AS n FROM c{i})")} SELECT n FROM c{depth}",
            "groupings in order" => $"WITH c0(n, v) AS (SELECT x, 7 FROM range(100) r(x)){Repeated(static i => $", c{i + 1} AS (SELECT n, sum(v) AS v FROM c{i} GROUP BY n)")} SELECT v FROM c{depth}",
            "merges" => $"WITH c0(n) AS (SELECT x FROM range(100) r(x)){Repeated(static i => $", c{i + 1} AS (SELECT a.n FROM c{i} a JOIN (SELECT x FROM range(100) r{i}(x)) b ON a.n = b.x)")} SELECT min(n) AS n FROM c{depth}",
            "limits" => $"WITH c0(n) AS (SELECT x FROM range(5000) r(x)){Repeated(static i => $", c{i + 1} AS (SELECT n + 1 AS n FROM c{i} WHERE n <> 4000 LIMIT {4000 - i})")} SELECT min(n) AS n FROM c{depth}",
            "lists" => $"WITH c0(n) AS (SELECT 0){Repeated(static i => $", c{i + 1} AS (SELECT unnest([n + 1]) AS n FROM c{i})")} SELECT n FROM c{depth}",
            "unions" => $"WITH c0(n) AS (SELECT 7){Repeated(static i => $", c{i + 1} AS (SELECT n FROM c{i} UNION ALL SELECT {i} WHERE {i} < 0)")} SELECT n FROM c{depth}",
            _ => $"WITH t(k) AS (VALUES (3)) SELECT t0.k FROM t t0{Repeated(static i => $" JOIN t t{i + 1} ON t{i}.k = t{i + 1}.k")}",
        };
        foreach (int threads in (int[])[1, 4])
        {
            List<object?[]> rows = [];
            Exception? failed = null;
            Thread small = new(() => failed = Record.Exception(() => rows = RecursiveQueryTests.Rows(tables.Catalog, sql, threads)), maxStackSize: 512 << 10);
            small.Start();
            small.Join();
            Assert.Null(failed);
            Assert.Equal(first, Convert.ToInt64(rows[0][0]));
        }
    }

    private static string Repeated(int count, Func<int, string> part) => string.Concat(Enumerable.Range(0, count).Select(part));

    private static void Soon(int seconds, Action run)
    {
        long begun = Stopwatch.GetTimestamp();
        run();
        TimeSpan took = Stopwatch.GetElapsedTime(begun);
        Assert.True(took < TimeSpan.FromSeconds(seconds), $"took {took}");
    }
}
