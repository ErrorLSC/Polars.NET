using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>DuckDB's other names of functions, and the forms of functions that come beside their first: answers as DuckDB 2.0.1 gives them.</summary>
public class SqlOtherNameTests
{
    private const string Numbers = "FROM (VALUES (1), (2), (4)) t(x)";

    [Theory]
    [InlineData($"SELECT mean(x), arbitrary(x), argmax(x, x), argmin(x, x), countif(x > 1), count_star(), count(), quantile(x, 0.5), sum_no_overflow(x) {Numbers}", "2.3333333333333335|1|4|1|2|3|3|2|7")]
    [InlineData($"SELECT mean(x) FILTER (WHERE x > 1), count() FILTER (WHERE x > 1) {Numbers}", "3|2")]
    [InlineData($"SELECT rank_dense() OVER (ORDER BY x), mean(x) OVER (ORDER BY x) {Numbers} ORDER BY x", "1|1/2|1.5/3|2.3333333333333335")]
    [InlineData("SELECT add(1, 2), subtract(5, 2), multiply(3, 4), subtract(5), divide(-7, 2), divide(7::DOUBLE, 2), divide(7, 0)", "3|3|12|-5|-3|3.5|NULL")]
    [InlineData("SELECT add(DATE '2024-01-01', 3), date_add(TIMESTAMP '2024-01-01 01:00:00', INTERVAL '2 days')", "2024-01-04|2024-01-03 01:00:00")]
    [InlineData("SELECT like_escape('a%c', 'a$%c', '$'), not_like_escape('a%c', 'a$%c', '$'), ilike_escape('A%c', 'a$%C', '$'), not_ilike_escape('A%c', 'a$%C', '$')", "true|false|true|false")]
    [InlineData("SELECT constant_or_null(x, y) FROM (VALUES (1, 2), (1, NULL)) t(x, y)", "1/NULL")]
    [InlineData("SELECT list_extract([4, 5], 2), list_element([4, 5], 9), array_extract('héllo', 2), array_extract({'a': 1, 'b': 2}, 'b')", "5|NULL|é|2")]
    [InlineData("SELECT list_value(1, NULL), list_pack('a'), array_value(1, 2), typeof(array_value(1, 2)), array_has([1, 2], 2)", "[1, NULL]|[a]|[1, 2]|INTEGER[2]|true")]
    [InlineData("SELECT apply([1, 2], x -> x + 1), filter([1, 2], x -> x > 1)", "[2, 3]|[2]")]
    [InlineData("SELECT pg_typeof([1]), get_type('a'), weekday(DATE '2021-08-03'), datetrunc('month', DATE '2021-08-03')::DATE", "integer[]|VARCHAR|2|2021-08-01")]
    [InlineData("SELECT ROW(1, 2) = (1, 2), (1, 2) IN (ROW(1, 2))", "true|true")]
    [InlineData("SELECT l[1:5:2], l[:-:-1], l[4:1:-2], l[:-:3] FROM (VALUES ([1, 2, 3, 4, 5]), ([NULL, 7]), (NULL)) t(l)", "[1, 3, 5]|[5, 4, 3, 2, 1]|[4, 2]|[1, 4]/[NULL]|[7, NULL]|[7]|[NULL]/NULL|NULL|NULL|NULL")]
    [InlineData("SELECT length(l), len(s), concat(l, [9]), concat(l, NULL) FROM (VALUES ([1, 2], 'abc'), (NULL, NULL)) t(l, s)", "2|3|[1, 2, 9]|[1, 2]/NULL|NULL|[9]|[]")]
    [InlineData("SELECT regexp_extract('ABC', 'b', 'i'), regexp_extract_all('ABb', 'b', 'i')", "B|[B, b]")]
    // Numbers below 0 count from the end, in a list as in a text.
    [InlineData("SELECT [4, 5, 6][-1], [4, 5, 6][-4], [4, 5, 6][-2:], [4, 5, 6][:-2], [4, 5, 6][-9:-3], [4, 5, 6][2:-9], list_slice([4, 5, 6], -1, -3, -1)", "6|NULL|[5, 6]|[4, 5]|[4]|[]|[6, 5, 4]")]
    [InlineData("SELECT n, l[n], l[n:], l[:n], l[-2:n] FROM (VALUES ([4, 5, 6])) t(l), (VALUES (-4), (-1), (0), (1), (4), (NULL)) w(n) ORDER BY n NULLS LAST", "-4|NULL|[4, 5, 6]|[]|[]/-1|6|[6]|[4, 5, 6]|[5, 6]/0|NULL|[4, 5, 6]|[]|[]/1|4|[4, 5, 6]|[4]|[]/4|NULL|[]|[4, 5, 6]|[5, 6]/NULL|NULL|NULL|NULL|NULL")]
    // A NULL list has no items to the function, and makes || NULL.
    [InlineData("SELECT list_concat([1], l), list_concat(l, l), list_concat(l, NULL), list_concat([1], NULL), [1] || l FROM (VALUES (NULL::INTEGER[])) t(l)", "[1]|[]|[]|[1]|NULL")]
    [InlineData("SELECT map_from_entries(l) FROM (VALUES ([{'k': 1, 'v': 2}, {'k': 3, 'v': NULL}]), (NULL)) t(l)", "{1=2, 3=NULL}/NULL")]
    // An entry of each key and the value at its place.
    [InlineData("SELECT map(k, v), map(k, v)[2] FROM (VALUES ([1, 2], ['a', NULL]), (NULL, ['a']), ([2], ['c'])) t(k, v)", "{1=a, 2=NULL}|NULL/NULL|NULL/{2=c}|c")]
    public void OneAnswersAsDuckDB(string sql, string answer) => Assert.Equal(answer, SqlAnswers.Of(sql));

    [Theory]
    [InlineData("SELECT map(k, ['a']) FROM (VALUES ([1, 2])) t(k)", "as many values as keys")]
    [InlineData("SELECT map(k, ['a', 'b']) FROM (VALUES ([1, 1])) t(k)", "is given a key twice")]
    [InlineData("SELECT map_from_entries(l) FROM (VALUES ([{'k': 1, 'v': 2}, {'k': 1, 'v': 3}])) t(l)", "map_from_entries() is given a key twice")]
    [InlineData("SELECT [1, 2][1:2:0]", "A slice's step is not 0")]
    [InlineData("SELECT 'abc'[1:3:2]", "A slice of a text has no step")]
    [InlineData("SELECT regexp_matches()", "regexp_matches() takes more than 0 argument(s)")]
    [InlineData("SELECT add(1, 2, 3)", "add() takes another number of arguments than 3")]
    public void WhatHasNoAnswer_SaysWhy(string sql, string why) => Assert.Contains(why, Assert.ThrowsAny<Exception>(() => SqlAnswers.Of(sql)).Message);

    /// <summary>A view keeps its text: the forms come back out of it as they were written.</summary>
    [Fact]
    public void AViewOfThem_IsReadAgain()
    {
        using SqlCatalog catalog = new();
        catalog.Execute("CREATE VIEW v AS SELECT [1, 2, 3, 4][:-:-2] AS a, [1, 2, 3, 4][2:4:2] AS b, ROW(1, 2) = (1, 2) AS c, mean(x) AS d FROM (VALUES (1), (2)) t(x)");
        Assert.Equal([(2, 2, true, 1.5)], catalog.Query("SELECT len(a), len(b), c, d FROM v").ToList<(long, long, bool, double)>().Select(static r => ((int)r.Item1, (int)r.Item2, r.Item3, r.Item4)));
    }
}
