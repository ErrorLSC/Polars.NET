using System.Globalization;
using Polars.CSharp.Linq.Tests.Sql;
using Kaminari.Samidare.Sql;

namespace Inazuma.Tests;

/// <summary>A state led through the items of a list (<c>list_reduce</c>): DuckDB's values, over lists of every length up to one beyond a block's rows.</summary>
public sealed class SqlReduceTests
{
    // Lists of 0 to 6 items and one of 5000 in the middle, some null, with null items; texts beyond 12 bytes, which lie outside of their views.
    private const string Lists = """
        (SELECT i, CASE WHEN i % 11 = 3 THEN NULL WHEN i = 1500 THEN list_transform(range(5000), x -> CASE WHEN x % 700 = 5 THEN NULL ELSE x % 91 END)
            ELSE list_transform(range(i % 7), x -> CASE WHEN (x + i) % 13 = 0 THEN NULL ELSE (x * 7 + i) % 50 END) END AS l FROM range(3000) r(i)) t
        """;

    [Theory]
    [InlineData("list_reduce(l, (a, x) -> a + x, 0)")]
    [InlineData("list_reduce(l, (a, x) -> coalesce(a, 0) + coalesce(x, 1), 0)")]
    [InlineData("list_reduce(l, (a, x) -> greatest(a - 20, 0) + coalesce(x, 1), i)")] // the row's own first state
    [InlineData("list_reduce(l, (a, x) -> (a * 31 + coalesce(x, 7) + i) % 1000003, 17)")] // and a value of the row within
    [InlineData("list_reduce(l, (a, x, n) -> (a * 3 + coalesce(x, 0) * n) % 99991, 1)")]
    [InlineData("list_reduce(l, (a, x) -> a * 0.5 + x, 1.5::DOUBLE)")]
    [InlineData("list_reduce(l, (a, x) -> CASE WHEN x IS NULL THEN a WHEN a IS NULL OR x > a THEN x ELSE a END, NULL)")]
    [InlineData("CASE WHEN len(l) > 0 THEN list_reduce(l, (a, x) -> coalesce(a, 100) - coalesce(x, 1)) END")]
    [InlineData("CASE WHEN len(l) > 0 THEN list_reduce(l, (a, x, n) -> (coalesce(a, 0) * 10 + n) % 100003) END")]
    [InlineData("list_reduce(list_transform(l, x -> 'the number ' || x::VARCHAR), (a, x) -> CASE WHEN x IS NULL THEN a WHEN length(a) > 40 THEN right(x, 14) ELSE a || x END, 'begins with ' || i::VARCHAR)")]
    [InlineData("list_reduce(list_transform(l, x -> 'n' || x::VARCHAR), (a, x) -> coalesce(x, a), '')")] // the item as it is, the state as it was
    [InlineData("list_reduce(list_transform(l, x -> [x, i]), (a, x) -> CASE WHEN len(a) > 5 THEN x ELSE a || x END, [i])")]
    [InlineData("list_reduce(list_transform(l, x -> {'n': x, 's': 'the text of number ' || x::VARCHAR}), (a, x) -> CASE WHEN x.n IS NULL THEN a ELSE {'n': a.n + x.n, 's': greatest(a.s, x.s)} END, {'n': i, 's': ''})")]
    [InlineData("list_reduce(list_transform(l, x -> x > 20), (a, x) -> a <> coalesce(x, true), i % 2 = 0)")]
    [InlineData("list_reduce(l, (a, x) -> (a + coalesce(list_reduce([x, a, i], (b, y) -> (coalesce(b, 0) * 2 + coalesce(y, 0) + a) % 1009), 0)) % 1009, 0)")] // one within another, which reads the state around it
    [InlineData("list_reduce(list_filter(l, x -> x % 2 = 0), (a, x) -> a + x * 0.25, 0)")] // each state rounded to the type
    [InlineData("list_reduce(list_transform(l, x -> x::DECIMAL(9, 2) / 4), (a, x) -> a + coalesce(x, 0), 0.5)")]
    [InlineData("list_reduce(l, (i, l) -> i + coalesce(l, t.i), 0)")] // names of columns, of which the lambda's come first
    [InlineData("CASE WHEN len(l) > 0 THEN list_reduce(l, (a, x) -> a * 0.5::DOUBLE + x) END")] // a state wider than the first item, which stays as it is
    [InlineData("CASE WHEN len(l) > 0 THEN list_reduce(l, (a, x, n) -> coalesce(a, 0) + n * 0.25) END")]
    [InlineData("list_reduce(l, (a, x) -> {'rest': a.rest - coalesce(x, 1), 'n': a.n + 1}, {'rest': 9.5::DOUBLE, 'n': 0})")] // a first state of a type no item has
    [InlineData("list_reduce(l, (a, x) -> CASE WHEN length(a) > 30 THEN '' ELSE a END || coalesce(x::VARCHAR, '-') || ',', '')")]
    [InlineData("list_reduce(l, (a, x) -> list_append(a[len(a) - 2:], x), []::BIGINT[])")]
    [InlineData("list_reduce(NULL::INTEGER[], (a, x) -> a + x, i)")]
    [InlineData("array_reduce(l, (a, x) -> a + 1, 0) + reduce(l, lambda a, x: a + 1, 0)")]
    public void GivesDuckDBsValues(string value)
    {
        string sql = $"SELECT i, {value} AS v FROM {Lists} ORDER BY i";
        string? difference = SqlOracle.Difference(DuckDb(sql), SqlFunctionTests.Rows(new SqlCatalog(), sql));
        Assert.True(difference is null, difference);
    }

    /// <summary>In a filter, of an aggregate's list, in the branch of a CASE alone, and as a key.</summary>
    [Theory]
    [InlineData("SELECT i FROM {0} WHERE list_reduce(l, (a, x) -> a + coalesce(x, 0), 0) > 60 ORDER BY i")]
    [InlineData("SELECT i % 5 AS g, list_reduce(list(i ORDER BY i), (a, x) -> (a * 7 + x) % 10007, 0) AS v FROM {0} GROUP BY g ORDER BY g")]
    [InlineData("SELECT list_reduce(l, (a, x) -> a + coalesce(x, 0), 0) % 3 AS g, count(*) AS n FROM {0} GROUP BY g ORDER BY g")]
    [InlineData("SELECT i, CASE WHEN len(l) = 5 THEN list_reduce(l, (a, x) -> a + 100 // (len(l) - 4), 0) END AS v FROM {0} ORDER BY i")]
    public void WhereverAValueStands(string sql)
    {
        sql = string.Format(CultureInfo.InvariantCulture, sql, Lists);
        string? difference = SqlOracle.Difference(DuckDb(sql), SqlFunctionTests.Rows(new SqlCatalog(), sql));
        Assert.True(difference is null, difference);
    }

    [Fact]
    public void AListWithoutItems_HasNoFirstState_WhereNoneIsGiven()
    {
        Assert.StartsWith("list_reduce() of a list without items has no first state", Assert.Throws<InvalidOperationException>(() => One("list_reduce(list_filter([1], x -> x > 1), (a, x) -> a + x)")).Message);
        Assert.Equal(DBNull.Value, One("list_reduce(NULL::INTEGER[], (a, x) -> a + x)") ?? DBNull.Value);
    }

    /// <summary>What fails on an item fails the query, whatever comes behind it; not where the row, or the item, is not reached.</summary>
    [Fact]
    public void WhatFails_FailsWhereItIsReached()
    {
        Assert.Contains("'x'", Assert.ThrowsAny<Exception>(() => One("list_reduce(['1', 'x', 'y'], (a, x) -> a + CAST(x AS INTEGER), 0)")).Message);
        Assert.Equal(1, Convert.ToInt32(One("list_reduce(['1', 'x', 'y'], (a, x) -> CASE WHEN x > 'a' THEN a ELSE a + CAST(x AS INTEGER) END, 0)"), CultureInfo.InvariantCulture));
        Assert.Equal([null, 3L], SqlFunctionTests.Rows(new SqlCatalog(), "SELECT CASE WHEN i = 1 THEN list_reduce(['1', CASE WHEN i = 1 THEN '2' ELSE 'x' END], (a, x) -> a + CAST(x AS BIGINT), 0::BIGINT) END FROM range(2) r(i) ORDER BY i").Select(static r => r[0]));
    }

    [Theory]
    [InlineData("list_reduce([1, 2], x -> x)", "x -> x", "list_reduce() leads a state through the items of a list: its function names the state and the item, and may name the item's number")]
    [InlineData("list_reduce([1, 2])", "list_reduce([1, 2])", "list_reduce() takes 2 or 3 arguments, not 1")]
    [InlineData("list_reduce(5, (a, x) -> a)", "5", "list_reduce() takes a list, not INTEGER")]
    [InlineData("list_reduce([1, 2], 3)", "3", "list_reduce() takes a list and what an item makes of the state before it")]
    [InlineData("list_reduce([1, 2], (a, x) -> [a], 0)", "[a]", "The state of list_reduce() begins as INTEGER, and what is made of it is INTEGER[]")]
    public void WhatIsNoFold_IsToldAtItsPlace(string value, string place, string reason)
    {
        string sql = "SELECT " + value;
        SqlException error = Assert.Throws<SqlException>(() => SqlFunctionTests.Rows(new SqlCatalog(), sql));
        Assert.Equal((place, reason), (sql.Substring(error.Span.Start, error.Span.Length), error.Reason));
    }

    private static readonly string s_nowhere = Path.Combine(AppContext.BaseDirectory, "runtimes"); // (no table lies there)

    private static object? One(string value) => SqlFunctionTests.Rows(new SqlCatalog(), $"SELECT {value}").Single()[0];

    private static List<object?[]> DuckDb(string sql) => SqlOracle.DuckDbRows(s_nowhere, sql);
}
