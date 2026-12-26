#nullable enable
namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// The SQL frontend's functions over text, numbers and dates, its aggregates and window functions beyond TPC-DS's, run
/// on Polars against DuckDB over the same rows (nulls, empty and non-ASCII text, negative numbers, the days around a
/// year's end and before 1970). Where the frontend means something else than DuckDB, the values are stated.
/// </summary>
[Trait("Category", "Sql")]
[Collection(SqlTables.Collection)]
public class SqlFunctionTests
{
    const string Texts = "(VALUES ('  héllo wörld  '), ('xxabcxx'), (''), (NULL), ('a b a b'), ('日本語のテキスト'), ('a.b.c')) w(s)";
    const string Numbers = "(VALUES (-1.50), (1.50), (-0.25), (2.00), (0.00), (NULL), (-3.00)) w(v)";
    const string Days =
        "(VALUES (DATE '2024-02-29', TIMESTAMP '2024-02-29 13:45:56.789'), (DATE '2023-12-31', TIMESTAMP '2023-12-31 23:59:59'), "
        + "(DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00'), (DATE '1969-07-20', TIMESTAMP '1969-07-20 20:17:40.5'), (NULL, NULL), "
        + "(DATE '2021-08-15', TIMESTAMP '2021-08-15 06:00:00')) w(d, ts)";

    [Theory]
    // Text: spaces or the given characters trimmed; every occurrence replaced (no pattern characters); positions counted
    // in characters from 1, 0 where absent; padding to a length, a longer text cut; parts between separators.
    [InlineData($"SELECT s, trim(s) AS a, ltrim(s) AS b, rtrim(s) AS c, trim(s, 'x') AS d, ltrim(s, 'x ') AS e, rtrim(s, 'xc') AS f FROM {Texts} ORDER BY s")]
    [InlineData($"SELECT s, replace(s, 'b', 'ZZ') AS a, replace(s, 'ö', '') AS b, replace(s, 'a b', '$1') AS c, replace(s, '.', '\\') AS d FROM {Texts} ORDER BY s")]
    [InlineData($"SELECT s, strpos(s, 'b') AS a, instr(s, 'ö') AS b, strpos(s, '') AS c, strpos(s, 'a b') AS d, strpos(s, 'のテ') AS e, strpos(s, '.') AS f, strpos(s, 'b a') AS g FROM {Texts} ORDER BY s")]
    [InlineData($"SELECT s, lpad(s, 9, '*') AS a, rpad(s, 9, '-') AS b, lpad(s, 3, 'é') AS c, rpad(s, 0, 'x') AS d FROM {Texts} ORDER BY s")]
    [InlineData($"SELECT s, reverse(s) AS a, starts_with(s, 'xx') AS b, ends_with(s, 'xx') AS c, contains(s, 'b') AS d, contains(s, '.') AS e, character_length(s) AS f FROM {Texts} ORDER BY s")]
    [InlineData($"SELECT s, concat_ws('-', s, 'q', NULL, s) AS a, concat_ws(', ', NULL, s) AS b, ifnull(s, 'none') AS c, greatest(s, 'b') AS d, least(s, 'b', NULL) AS e FROM {Texts} ORDER BY s")]
    [InlineData($"SELECT s, split_part(s, ' ', 1) AS a, split_part(s, ' ', 2) AS b, split_part(s, 'b', 9) AS c, split_part(s, 'xx', 2) AS d, split_part(s, '.', 3) AS e FROM {Texts} ORDER BY s")]
    // Numbers: whole numbers of a decimal and of a double, below, above and towards zero; signs; remainders.
    [InlineData($"SELECT v, floor(v) AS a, ceil(v) AS b, ceiling(v) AS c, trunc(v) AS d, sign(v) AS e, floor(CAST(v AS DOUBLE)) AS f, ceil(CAST(v AS DOUBLE)) AS g, trunc(CAST(v AS DOUBLE)) AS h, sign(CAST(v AS DOUBLE)) AS i FROM {Numbers} ORDER BY v")]
    [InlineData("SELECT g, o, k, floor(k) AS a, ceil(k) AS b, sign(k - 2) AS c, mod(k, 2) AS d, mod(d, 2) AS e, greatest(k, o, 2) AS f, least(k, o) AS h, greatest(d, k) AS i, least(d, 1.6) AS j FROM t ORDER BY g, o")]
    [InlineData("SELECT v, sqrt(v) AS a, cbrt(v) AS b, exp(v) AS c, ln(v) AS d, log10(v) AS e, log2(v) AS f, log(v) AS g, log(2, v) AS h, power(v, 2) AS i, pow(2, v) AS j, degrees(v) AS k, radians(v) AS l, pi() AS m FROM (VALUES (0.5), (1.0), (4), (NULL)) w(v) ORDER BY v")]
    [InlineData("SELECT v, sin(v) AS a, cos(v) AS b, tan(v) AS c, asin(v / 10) AS d, acos(v / 10) AS e, atan(v) AS f, atan2(v, 2) AS g, sinh(v) AS h, cosh(v) AS i, tanh(v) AS j FROM (VALUES (0.5), (1.0), (4), (NULL), (-2)) w(v) ORDER BY v")]
    // Dates: the start of a year, quarter, month, week (Monday) and day, and of an hour, minute and second; fields;
    // boundaries between two days; a month's last day.
    [InlineData($"SELECT d, date_trunc('year', d) AS a, date_trunc('quarter', d) AS b, date_trunc('month', d) AS c, date_trunc('week', d) AS e, date_trunc('day', d) AS f FROM {Days} ORDER BY d")]
    [InlineData($"SELECT ts, date_trunc('year', ts) AS a, date_trunc('quarter', ts) AS b, date_trunc('month', ts) AS c, date_trunc('week', ts) AS e, date_trunc('day', ts) AS f, date_trunc('hour', ts) AS g, date_trunc('minute', ts) AS h, date_trunc('second', ts) AS i, date_trunc('microsecond', ts) AS j FROM {Days} ORDER BY ts")]
    [InlineData($"SELECT d, year(d) AS a, quarter(d) AS b, month(ts) AS c, day(d) AS e, dayofmonth(ts) AS f, dayofweek(d) AS g, dayofyear(d) AS h, hour(ts) AS i, minute(ts) AS j, second(ts) AS k FROM {Days} ORDER BY d")]
    [InlineData($"SELECT d, date_part('isodow', d) AS a, date_part('dow', ts) AS b, datepart('quarter', ts) AS c, EXTRACT(QUARTER FROM d) AS e, EXTRACT(DOW FROM d) AS f, EXTRACT(ISODOW FROM ts) AS g, EXTRACT(DOY FROM d) AS h FROM {Days} ORDER BY d")]
    [InlineData($"SELECT d, date_diff('week', d, DATE '2024-03-15') AS a, date_diff('week', DATE '2024-03-17', d) AS b, date_diff('week', d, DATE '2024-03-07') AS c FROM {Days} ORDER BY d")]
    [InlineData($"SELECT d, date_diff('day', d, DATE '2024-03-15') AS a, date_diff('month', d, DATE '2024-03-15') AS c, date_diff('quarter', d, DATE '2024-03-15') AS e, date_diff('year', d, DATE '2024-03-15') AS f, datediff('day', DATE '2024-03-15', d) AS g FROM {Days} ORDER BY d")]
    [InlineData($"SELECT ts, date_diff('hour', ts, TIMESTAMP '2024-03-01 00:30:00') AS a, date_diff('minute', ts, TIMESTAMP '2024-03-01 00:30:00') AS b, date_diff('second', ts, TIMESTAMP '2024-03-01 00:30:00') AS c, date_diff('day', ts, TIMESTAMP '2024-03-01 00:30:00') AS e, date_diff('month', ts, TIMESTAMP '2024-03-01 00:30:00') AS f, date_diff('year', TIMESTAMP '2024-03-01 00:30:00', ts) AS g FROM {Days} ORDER BY ts")]
    [InlineData($"SELECT d, last_day(d) AS a, last_day(ts) AS b FROM {Days} ORDER BY d")]
    // Parts are INTEGERs (the engine counts them in 8 or 16 bits): arithmetic on them; a date's time is midnight.
    [InlineData($"SELECT d, year(d) * 10000 + month(d) * 100 + day(d) AS a, month(d) * day(d) AS b, hour(ts) * 60 + minute(ts) AS c, hour(ts) * minute(ts) * second(ts) AS e, dayofyear(d) * dayofyear(d) AS f, hour(d) AS h, minute(d) AS i, second(d) AS j, date_part('hour', d) AS k, EXTRACT(MINUTE FROM d) AS l FROM {Days} ORDER BY d")]
    // Timestamps of nanoseconds (a day of them passes 32 bits many times over), nulls and ties.
    [InlineData("SELECT ts, v, date_trunc('day', ts) AS a, date_trunc('hour', ts) AS b, date_trunc('second', ts) AS c, date_trunc('month', ts) AS e, date_diff('minute', ts, TIMESTAMP '2020-01-02 00:00:00') AS f, date_diff('day', ts, TIMESTAMP '2020-03-02 00:00:00') AS h, hour(ts) * 100 + minute(ts) AS i, last_day(ts) AS j FROM n ORDER BY ts, v")]
    // Whole numbers of decimals of the widest precision, where the nearest whole number has a digit more.
    [InlineData("SELECT CAST(floor(v) AS VARCHAR) AS a, CAST(ceil(v) AS VARCHAR) AS b, CAST(trunc(v) AS VARCHAR) AS c FROM (VALUES (CAST('999999999999999999999999999999999999.99' AS DECIMAL(38,2))), (CAST('-999999999999999999999999999999999999.99' AS DECIMAL(38,2))), (CAST('1.50' AS DECIMAL(38,2))), (CAST('-1.50' AS DECIMAL(38,2))), (CAST('2.00' AS DECIMAL(38,2)))) w(v) ORDER BY v")]
    // Aggregates: the median and quantiles (between two values, or one of them), nulls skipped, no values null; whether
    // every or any condition holds; a value that is not null; conditions counted. Over groups, a table and windows.
    [InlineData("SELECT g, median(d) AS a, median(x) AS b, median(k) AS c, quantile_cont(o, 0.3) AS e, quantile_disc(o, 0.3) AS f, quantile_cont(d, 0.5) AS h, quantile_disc(d, 0.75) AS i FROM t WHERE x IS NULL OR NOT isnan(x) GROUP BY g ORDER BY g")]
    [InlineData("SELECT median(v) AS a, quantile_cont(v, 0) AS b, quantile_cont(v, 1) AS c, quantile_cont(v, 0.25) AS d, quantile_disc(v, 0.25) AS e, quantile_disc(v, 0.3) AS f, quantile_disc(v, 0.5) AS g, quantile_disc(v, 1) AS h, quantile_disc(v, 0) AS i FROM (VALUES (4), (1), (3), (2), (NULL)) w(v)")]
    [InlineData("SELECT g, bool_and(k > 1) AS a, bool_or(k > 1) AS b, bool_and(o < 3) AS c, bool_or(k IS NULL) AS e, any_value(k) AS f, any_value(s) AS h, count_if(o = 1) AS i, count_if(k IS NULL) AS j FROM t GROUP BY g ORDER BY g")]
    [InlineData("SELECT g, any_value(k) AS a, any_value(d) AS b FROM t WHERE o > 1 GROUP BY g ORDER BY g")]
    [InlineData("SELECT median(k) AS a, bool_and(k > 5) AS b, bool_or(k > 5) AS c, any_value(k) AS d, quantile_cont(k, 0.5) AS f FROM t WHERE o > 9")]
    [InlineData("SELECT g, o, median(o) OVER (PARTITION BY g) AS a, bool_or(k IS NULL) OVER (PARTITION BY g) AS b, count_if(d > 1) OVER (ORDER BY g, o) AS c, count_if(k = 2) OVER () AS e FROM t ORDER BY g, o")]
    // Windows: n buckets as even as they go (more buckets than rows, one bucket), the share of rows before a row and up
    // to it with its peers; keys with ties and nulls, in both directions; partitions of one row.
    [InlineData("SELECT g, o, ntile(2) OVER (ORDER BY g, o) AS a, ntile(4) OVER (ORDER BY g DESC, o) AS b, ntile(1) OVER (ORDER BY o) AS c, ntile(9) OVER (ORDER BY g, o) AS d, ntile(2) OVER (PARTITION BY g ORDER BY o) AS e, ntile(3) OVER (PARTITION BY o ORDER BY g DESC) AS f FROM t ORDER BY g, o")]
    [InlineData("SELECT g, o, percent_rank() OVER (ORDER BY k) AS a, cume_dist() OVER (ORDER BY k) AS b, percent_rank() OVER (PARTITION BY g ORDER BY k DESC, o) AS c, cume_dist() OVER (PARTITION BY g ORDER BY d DESC) AS d, percent_rank() OVER (PARTITION BY g, o ORDER BY k) AS e, cume_dist() OVER (ORDER BY g) AS f FROM t ORDER BY g, o")]
    public void Gives_DuckDBs_rows(string sql)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = TpcdsSqlResultTests.DuckDbRows(dir, sql);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = TpcdsSqlResultTests.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    /// The bytes of a text, not its characters (DuckDB's octet_length reads blobs); ISO's every(), which DuckDB lacks;
    /// conditions counted over no rows are 0, as a count is (DuckDB sums them: NULL).
    [Fact]
    public void Values_DuckDB_does_not_give()
    {
        var catalog = SqlEndToEndTests.Data.Value.Catalog;
        var bytes = TpcdsSqlResultTests.Run(catalog, "SELECT octet_length(s) AS n FROM (VALUES ('héllo'), (''), (NULL)) w(s) ORDER BY s");
        Assert.Equal([null, 0L, 6L], bytes.Select(row => row[0] is null ? (long?)null : Convert.ToInt64(row[0])));
        var every = TpcdsSqlResultTests.Run(catalog, "SELECT g, every(o < 3) AS a, every(k > 1) AS b FROM t GROUP BY g ORDER BY g");
        Assert.Equal([(false, (bool?)false), (true, true), (true, true)], every.Select(row => ((bool)row[1]!, (bool?)row[2])));
        var none = TpcdsSqlResultTests.Run(catalog, "SELECT count_if(k > 5) AS n, every(k > 5) AS e FROM t WHERE o > 9");
        Assert.Equal(0L, Convert.ToInt64(none[0][0]));
        // A part of NULL is NULL (DuckDB asks for its type).
        Assert.Null(Assert.Single(TpcdsSqlResultTests.Run(catalog, "SELECT year(NULL) AS y"))[0]);
        // NaN is above every number, so its sign is 1 (DuckDB: 0).
        var sign = TpcdsSqlResultTests.Run(catalog, "SELECT sign(x) AS s FROM t WHERE isnan(x)");
        Assert.Equal(1, Convert.ToInt32(Assert.Single(sign)[0]));
        // A date truncated to a year, a quarter, a month, a week or a day is a date (DuckDB: a timestamp); to an hour, a timestamp.
        var truncated = TpcdsSqlResultTests.Run(catalog, "SELECT date_trunc('month', d) AS a, date_trunc('hour', d) AS b FROM (VALUES (DATE '2024-02-29')) w(d)");
        Assert.IsType<DateOnly>(truncated[0][0]);
        Assert.IsType<DateTime>(truncated[0][1]);
        var unknown = TpcdsSqlResultTests.Run(catalog, "SELECT g, count_if(d > 1) AS n FROM t GROUP BY g ORDER BY g");
        Assert.Equal([2L, 1L, 0L], unknown.Select(row => Convert.ToInt64(row[1])));
        Assert.Null(none[0][1]);
    }
}
