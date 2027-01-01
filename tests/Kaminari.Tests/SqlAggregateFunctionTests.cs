using Kaminari.Samidare.Sql;

namespace Kaminari.Tests;

/// <summary>Aggregates and windows beyond SQL's own, against what DuckDB answers: of groups, of some rows, over frames, and where there are no, few or equal values.</summary>
public sealed class SqlAggregateFunctionTests
{
    private const string Few = "(VALUES (1), (2), (10), (4), (NULL)) t(x)", Same = "(VALUES (1), (1), (1), (1)) t(x)", None = "range(0) t(x)";

    [Theory]
    [InlineData($"SELECT round(skewness(x), 9), round(kurtosis(x), 9), round(kurtosis_pop(x), 9) FROM {Few}", "1.469334548|2.030769231|-0.929230769")]
    [InlineData($"SELECT skewness(x), kurtosis(x), kurtosis_pop(x) FROM {Same}", "NULL|NULL|NULL")]
    [InlineData("SELECT skewness(x), kurtosis(x), kurtosis_pop(x) FROM range(2) t(x)", "NULL|NULL|-2")]
    [InlineData($"SELECT product(x), product(DISTINCT x), product(x) FILTER (WHERE x > 1) FROM {Few}", "80|80|80")]
    [InlineData("SELECT fsum(x), favg(x), kahan_sum(x), sumkahan(DISTINCT x) FROM (VALUES (0.1::DOUBLE), (0.2), (0.3), (1e16), (-1e16)) t(x)", "0.6|0.12|0.6|0.6")]
    [InlineData($"SELECT product(x), fsum(x), skewness(x), mad(x), histogram(x), entropy(x), approx_top_k(x, 3), sem(x), geomean(x) FROM {None}", "NULL|NULL|NULL|NULL|NULL|0|NULL|NULL|NULL")]
    [InlineData("SELECT decimal_average(x), typeof(decimal_average(x)) FROM (VALUES (1.25), (1.26)) t(x)", "1.26|DECIMAL(3,2)")]
    [InlineData("SELECT decimal_average(x) FROM (VALUES (-1.25), (-1.24)) t(x)", "-1.24")]
    [InlineData("SELECT geomean(x), geometric_mean(x) FROM (VALUES (1), (4), (NULL)) t(x)", "2|2")]
    [InlineData("SELECT round(sem(x), 9) FROM (VALUES (1), (2), (10)) t(x)", "2.325383282")]
    [InlineData("SELECT round(wavg(x, w), 9), round(weighted_avg(x, w), 9) FROM (VALUES (1, 2), (3, 4), (NULL, 5), (6, NULL)) t(x, w)", "2.333333333|2.333333333")]
    [InlineData($"SELECT mad(x), mad(DISTINCT x % 2) FROM {Few}", "1.5|0.5")]
    [InlineData("SELECT mad(x) FROM (VALUES (DATE '2020-01-01'), (DATE '2020-01-05'), (DATE '2020-02-05')) t(x)", "4.00:00:00")]
    [InlineData("SELECT round(entropy(x), 9), entropy(DISTINCT x), entropy(x) FILTER (WHERE x = 2) FROM (VALUES (1), (2), (2), (NULL)) t(x)", "0.918295834|1|0")]
    [InlineData("SELECT histogram(x), histogram(DISTINCT x) FROM (VALUES ('b'), ('a text of some length'), ('b'), (NULL)) t(x)", "{a text of some length=1, b=2}|{a text of some length=1, b=1}")]
    [InlineData("SELECT histogram(x, [5, 2, 2]), histogram(x, [2, 20]), histogram_exact(x, [7, 3]) FROM range(10) t(x)", "{2=3, 5=3, 9223372036854775807=4}|{2=3, 20=7}|{3=1, 7=1, 9223372036854775807=8}")]
    [InlineData("SELECT approx_top_k(x, 2), approx_top_k(x, 9) FROM (VALUES (5), (2), (9), (3), (3), (NULL)) t(x)", "[3, 5]|[3, 5, 2, 9]")]
    [InlineData("SELECT approx_quantile(x, 0.5), approx_quantile(x, [0.25, 0.9]), reservoir_quantile(x, 0.5, 100) FROM range(10) t(x)", "4|[2, 8]|4")]
    [InlineData("SELECT approx_quantile(x, 0.5) FROM (VALUES (DATE '2020-01-01'), (DATE '2020-01-05')) t(x)", "2020-01-03")]
    [InlineData("SELECT quantile_cont(x, [0.25, 0.5]), quantile_disc(x, [0.5, 0.25]), quantile(x, [0.5]) FILTER (WHERE x > 9) FROM range(4) t(x)", "[0.75, 1.5]|[1, 0]|NULL")]
    [InlineData("SELECT sum(x), sum(DISTINCT x), sum(x) FILTER (WHERE x IS NULL) FROM (VALUES (true), (false), (true), (NULL)) t(x)", "2|1|NULL")]
    [InlineData("SELECT count(DISTINCT (a, b)), count((a, b)) FROM (VALUES (1, 2), (1, 2), (NULL, 2), (NULL, NULL), (NULL, NULL)) t(a, b)", "3|5")]
    [InlineData($"SELECT max(x, 2), min(x, 2), max(x, 9), min(DISTINCT x % 2, 3) FROM {Few}", "[10, 4]|[1, 2]|[10, 4, 2, 1]|[0, 1]")]
    [InlineData("SELECT max(list_median(l)), sum(DISTINCT list_entropy(l)), list(list_mad(l) ORDER BY list_median(l) DESC), count(*) FILTER (WHERE list_median(l) > 2) FROM (VALUES ([1, 2]), ([3, 3, 9]), (NULL)) t(l)", "3|1.9182958340544896|[0, 0.5, NULL]|1")]
    [InlineData("SELECT x % 2, max(list_median([x, 9])), list_median(list(x)) FROM range(5) t(x) GROUP BY 1 ORDER BY 1", "0|6.5|2/1|6|2")]
    public void Of_a_group(string sql, string expected) => Assert.Equal(expected, SqlAnswers.Of(sql));

    private const string Keyed = "(VALUES (1, 'x', 1), (2, NULL, 5), (3, 'z', 3), (4, 'w', NULL)) t(i, a, b)";

    [Theory]
    [InlineData($"SELECT arg_max(a, b), arg_max_null(a, b), arg_max_nulls_last(a, b), arg_min_null(a, b), arg_min_nulls_last(a, b) FROM {Keyed}", "z|NULL|NULL|x|x")]
    [InlineData($"SELECT arg_max(a, b, 2), arg_min(a, b, 2), arg_max_nulls_last(a, b, 9), arg_min_nulls_last(a, b, 3) FROM {Keyed}", "[z, x]|[x, z]|[NULL, z, x, w]|[x, z, NULL]")]
    [InlineData($"SELECT arg_max_null(a, b) FILTER (WHERE b < 5), arg_min_nulls_last(a, b) FILTER (WHERE b IS NULL), max_by(a, b, 2) FILTER (WHERE b > 9) FROM {Keyed}", "z|w|NULL")]
    [InlineData($"SELECT arg_max(a, b) OVER (ORDER BY i), arg_max_null(a, b) OVER (ORDER BY i), arg_min(a, b) OVER (ORDER BY i ROWS 1 PRECEDING) FROM {Keyed} ORDER BY i", "x|x|x/x|NULL|x/z|NULL|z/z|NULL|z")]
    public void The_row_of_a_key(string sql, string expected) => Assert.Equal(expected, SqlAnswers.Of(sql));

    [Theory]
    [InlineData("list(x) OVER (ORDER BY x)", "[1]/[1, 2]/[1, 2, 3]/[1, 2, 3, 4]")]
    [InlineData("list(x) OVER (ORDER BY x DESC)", "[4, 3, 2, 1]/[4, 3, 2]/[4, 3]/[4]")]
    [InlineData("list(x) OVER (ORDER BY x ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)", "[2, 3, 4]/[3, 4]/[4]/NULL")]
    [InlineData("list(x) OVER (ORDER BY x // 2 GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES)", "[1]/[1, 2]/[1, 3]/[2, 3, 4]")]
    [InlineData("list(x) FILTER (WHERE x % 2 = 0) OVER (ORDER BY x)", "NULL/[2]/[2]/[2, 4]")]
    [InlineData("list(DISTINCT x % 2) OVER (ORDER BY x ROWS 2 PRECEDING)", "[1]/[1, 0]/[1, 0]/[0, 1]")]
    [InlineData("string_agg(x::VARCHAR, '-' ORDER BY x::VARCHAR DESC) OVER (ORDER BY x)", "1/2-1/3-2-1/4-3-2-1")]
    [InlineData("max(x, 2) OVER (ORDER BY x)", "[1]/[2, 1]/[3, 2]/[4, 3]")]
    [InlineData("last(x ORDER BY -x) OVER (ORDER BY x ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)", "1/2/3/4")]
    [InlineData("product(x) OVER (ORDER BY x)", "1/2/6/24")]
    [InlineData("favg(DISTINCT x) OVER (ORDER BY x ROWS 1 PRECEDING)", "1/1.5/2.5/3.5")]
    [InlineData("median(x) OVER (ORDER BY x)", "1/1.5/2/2.5")]
    [InlineData("mad(x) OVER (ORDER BY x)", "0/0.5/1/1")]
    [InlineData("entropy(x) OVER (ORDER BY x ROWS 1 PRECEDING)", "0/1/1/1")]
    [InlineData("map_values(histogram(x, [2, 3]) OVER (ORDER BY x))", "[1, 0]/[2, 0]/[2, 1]/[2, 1, 1]")]
    [InlineData("kurtosis_pop(x) OVER (PARTITION BY x % 2)", "-2/-2/-2/-2")]
    public void Over_a_frame(string window, string expected) => Assert.Equal(expected, SqlAnswers.Of($"SELECT {window} FROM range(1, 5) t(x) ORDER BY x"));

    [Theory]
    [InlineData("(1, 1), (2, NULL), (3, 4), (4, NULL)", "1/2/4/5")]
    [InlineData("(0, NULL), (1, 1.5::DOUBLE), (2, NULL), (5, 4), (6, NULL)", "0.875/1.5/2.125/4/4.625")]
    [InlineData("(1, NULL), (2, 5), (3, NULL)", "5/5/5")]
    [InlineData("(1, DATE '2020-01-01'), (2, NULL), (3, DATE '2020-01-04')", "2020-01-01/2020-01-02/2020-01-04")]
    [InlineData("(1, 1.5::DOUBLE), (2, NULL), (3, 'nan'::DOUBLE), (4, 3)", "1.5/2/NaN/3")]
    public void Missing_values_are_filled(string rows, string expected) => Assert.Equal(expected, SqlAnswers.Of($"SELECT fill(x) OVER (ORDER BY i) FROM (VALUES {rows}) t(i, x) ORDER BY i"));

    /// <summary>Of many groups by several threads the same as of each alone: states that are put together, and values as frequent by the place of their first row.</summary>
    [Fact]
    public void Of_many_rows()
    {
        const string Made = "round(skewness(v), 6), round(kurtosis(v), 6), round(entropy(v), 6), mad(v), map_values(histogram(v % 5)), approx_top_k(v, 3)";
        string all = SqlAnswers.Of($"SELECT {Made} FROM (SELECT x % 3 AS g, x * x % 11 AS v FROM range(60000) t(x)) GROUP BY g ORDER BY g");
        string[] each = [.. Enumerable.Range(0, 3).Select(static g => SqlAnswers.Of($"SELECT {Made} FROM (SELECT x * x % 11 AS v FROM range({g}, 60000, 3) t(x))"))];
        Assert.Equal(string.Join('/', each), all);
    }

    [Theory]
    [InlineData("SELECT decimal_average(x) FROM range(3) t(x)", "decimal_average() is of a DECIMAL")]
    [InlineData("SELECT histogram(x, range(3)) FROM range(3) t(x)", "The bounds of histogram() are a list written out")]
    [InlineData("SELECT approx_top_k(x, 0) FROM range(3) t(x)", "approx_top_k() takes how many values to give as a whole number from 1")]
    [InlineData("SELECT fill(x) OVER () FROM range(3) t(x)", "fill() needs one ORDER BY key in its window")]
    [InlineData("SELECT list(x ORDER BY -x) OVER (ORDER BY x) FROM range(3) t(x)", "ORDER BY inside list() is, beside an order of its window, by its argument alone")]
    public void Refused_by_name(string sql, string message) => Assert.StartsWith(message, Assert.Throws<SqlException>(() => SqlAnswers.Of(sql)).Message);
}
