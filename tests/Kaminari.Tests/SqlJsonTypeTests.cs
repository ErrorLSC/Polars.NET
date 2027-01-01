using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>SQL's type JSON: a text with a mark, which goes where the value goes. Answers as DuckDB 2.0.1 gives them.</summary>
public class SqlJsonTypeTests
{
    [Theory]
    [InlineData("""SELECT '{"a": 1}'::JSON, typeof('1'::JSON), TRY_CAST('x' AS JSON), typeof(NULL::JSON)""", """{"a": 1}|JSON|NULL|JSON""")]
    // Out of it: its text, or what it says.
    [InlineData("""SELECT typeof('"a"'::JSON::VARCHAR), '"a"'::JSON::VARCHAR, '5'::JSON::INTEGER, '"2024-01-31"'::JSON::DATE, 'null'::JSON::INTEGER""", """VARCHAR|"a"|5|2024-01-31|NULL""")]
    // Compared by its text, with a text too.
    [InlineData("""SELECT '{"a":1}'::JSON = '{"a": 1}'::JSON, j = s, j IN (s, 'x') FROM (SELECT '"x"'::JSON AS j, '"x"' AS s)""", "false|true|true")]
    [InlineData("""SELECT typeof(j -> 'a'), typeof(j ->> 'a'), typeof(json_extract(j, '$.*')), typeof(from_json(j, '{"a": "JSON"}')) FROM (SELECT '{"a": 1}'::JSON AS j)""", "JSON|VARCHAR|JSON[]|STRUCT(a JSON)")]
    [InlineData("""SELECT j.a, j['a']['b'], j.a.c[0] FROM (SELECT '{"a":{"b":"x","c":[7]}}'::JSON AS j)""", """{"b":"x","c":[7]}|"x"|7""")]
    // Where it meets a text that is JSON both are.
    [InlineData("SELECT typeof(coalesce(j, s)), typeof([j, s]), typeof(nullif(j, '2')), typeof(upper(j)), typeof(j || s) FROM (SELECT '1'::JSON AS j, '2' AS s)", "JSON|JSON[]|JSON|VARCHAR|VARCHAR")]
    [InlineData("SELECT typeof(max(j)), typeof(list(j)), typeof(first(j)) FROM (SELECT '1'::JSON AS j UNION ALL SELECT '2')", "JSON|JSON[]|JSON")]
    [InlineData("SELECT typeof(unnest([j])), typeof(s.x), typeof(lag(j) OVER (ORDER BY j)) FROM (SELECT '1'::JSON AS j, {'x': '1'::JSON} AS s)", "JSON|JSON|JSON")]
    public void OneAnswersAsDuckDB(string sql, string answer) => Assert.Equal(answer, SqlAnswers.Of(sql));

    [Theory]
    [InlineData("SELECT 'x'::JSON", "'x' is no JSON")]
    [InlineData("SELECT coalesce(j, s) FROM (SELECT NULL::JSON AS j, 'x' AS s)", "'x' is no JSON")]
    [InlineData("SELECT '1'::JSON + 1", "JSON")]
    public void WhatIsNone_SaysSo(string sql, string why) => Assert.Contains(why, Assert.ThrowsAny<Exception>(() => SqlAnswers.Of(sql)).Message);

    /// <summary>The mark is a column's: of a table, one made of a query, a view.</summary>
    [Fact]
    public void AColumnKeepsIt()
    {
        using SqlCatalog catalog = new();
        catalog.Execute("CREATE TABLE t (id INTEGER, j JSON)");
        catalog.Execute("""INSERT INTO t VALUES (1, '{"a":1}'), (2, NULL)""");
        Assert.Contains("is no JSON", Assert.ThrowsAny<Exception>(() => catalog.Execute("INSERT INTO t VALUES (3, 'x')")).Message);
        catalog.Execute("CREATE TABLE made AS SELECT j FROM t");
        catalog.Execute("CREATE VIEW seen AS SELECT j AS k FROM made");
        foreach (string from in (string[])["SELECT typeof(j) FROM t", "SELECT typeof(j) FROM made", "SELECT typeof(k) FROM seen"])
            Assert.Equal(["JSON", "JSON"], catalog.Query(from.ToString()).ToList<string>());
        Assert.Equal(["""{"a":1}""", null], catalog.Query("SELECT j FROM t ORDER BY id").ToList<string?>());
    }
}
