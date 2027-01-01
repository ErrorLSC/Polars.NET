#nullable enable
namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// Queries whose rows DuckDB gives too, over the tables of <see cref="SqlOracle.WriteTables"/>: run on Polars
/// (SqlFunctionTests, SqlSyntaxTests) and on the managed engine (Inazuma.Tests links this file).
/// </summary>
public static class SqlCases
{
    internal const string Texts = "(VALUES ('  héllo wörld  '), ('xxabcxx'), (''), (NULL), ('a b a b'), ('日本語のテキスト'), ('a.b.c')) w(s)";
    internal const string Numbers = "(VALUES (-1.50), (1.50), (-0.25), (2.00), (0.00), (NULL), (-3.00)) w(v)";
    internal const string Days =
        "(VALUES (DATE '2024-02-29', TIMESTAMP '2024-02-29 13:45:56.789'), (DATE '2023-12-31', TIMESTAMP '2023-12-31 23:59:59'), "
        + "(DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00'), (DATE '1969-07-20', TIMESTAMP '1969-07-20 20:17:40.5'), (NULL, NULL), "
        + "(DATE '2021-08-15', TIMESTAMP '2021-08-15 06:00:00')) w(d, ts)";

    internal const string Weeks =
        "(VALUES (DATE '2024-12-30'), (DATE '2021-01-01'), (DATE '2020-12-31'), (DATE '2023-01-01'), (DATE '2026-01-01'), (DATE '2018-12-31'), (DATE '2016-01-03'), "
        + "(DATE '2000-12-31'), (DATE '2001-01-01'), (DATE '1969-07-20'), (DATE '0401-10-31'), (DATE '0009-06-15'), (NULL)) w(d)";

    internal const string SyntaxTexts = "(VALUES ('  héllo wörld  '), ('xxabcxx'), (''), (NULL), ('a b a b')) w(s)";

    /// <summary>
    /// Functions over text, numbers and dates, aggregates and window functions beyond TPC-DS's (nulls, empty and
    /// non-ASCII text, negative numbers, the days around a year's end and before 1970).
    /// </summary>
    public static TheoryData<string> Functions =>
    [
        // Slices of a text and a character of it: from 1, below 0 from its end, 0 before the first.
        "SELECT s, s[2:] AS a, s[:3] AS b, s[:] AS c, s[0:2] AS d, s[0:0] AS e, s[-3:] AS f, s[-3:-2] AS g, s[:-2] AS h, s[5:2] AS i, s[20:30] AS j, s[-100:3] AS k, s[-100:-3] AS l, s[2:-2] AS m, s[-4:5] AS n FROM txt ORDER BY s",
        "SELECT s, s[1] AS a, s[3] AS b, s[0] AS c, s[-1] AS d, s[-2] AS e, s[50] AS f, s[-50] AS g, s[2:5][2:3] AS h, s[2:5][1] AS i, 'héllo'[2:3] AS j, array_slice(s, 2, 3) AS k, list_slice(s, -3, -1) AS l FROM txt ORDER BY s",
        // Text: spaces or the given characters trimmed; every occurrence replaced (no pattern characters); positions counted
        // in characters from 1, 0 where absent; padding to a length, a longer text cut; parts between separators.
        $"SELECT s, trim(s) AS a, ltrim(s) AS b, rtrim(s) AS c, trim(s, 'x') AS d, ltrim(s, 'x ') AS e, rtrim(s, 'xc') AS f FROM {Texts} ORDER BY s",
        $"SELECT s, replace(s, 'b', 'ZZ') AS a, replace(s, 'ö', '') AS b, replace(s, 'a b', '$1') AS c, replace(s, '.', '\\') AS d FROM {Texts} ORDER BY s",
        $"SELECT s, strpos(s, 'b') AS a, instr(s, 'ö') AS b, strpos(s, '') AS c, strpos(s, 'a b') AS d, strpos(s, 'のテ') AS e, strpos(s, '.') AS f, strpos(s, 'b a') AS g FROM {Texts} ORDER BY s",
        $"SELECT s, lpad(s, 9, '*') AS a, rpad(s, 9, '-') AS b, lpad(s, 3, 'é') AS c, rpad(s, 0, 'x') AS d FROM {Texts} ORDER BY s",
        $"SELECT s, reverse(s) AS a, starts_with(s, 'xx') AS b, ends_with(s, 'xx') AS c, contains(s, 'b') AS d, contains(s, '.') AS e, character_length(s) AS f FROM {Texts} ORDER BY s",
        $"SELECT s, concat_ws('-', s, 'q', NULL, s) AS a, concat_ws(', ', NULL, s) AS b, ifnull(s, 'none') AS c, greatest(s, 'b') AS d, least(s, 'b', NULL) AS e FROM {Texts} ORDER BY s",
        // Beside a text a number, a boolean, a date or a time is the text CAST makes of it. (Of a timestamp Polars makes another: Kaminari.Tests.)
        $"SELECT v, v || '!' AS a, 'n' || v || 1 || true AS b, 1 || 2 AS c, concat(v, NULL, 1.50, CAST(v AS DOUBLE)) AS d, concat_ws('-', v, 7, NULL, 'x') AS e FROM {Numbers} ORDER BY v",
        $"SELECT d, d || ' ' || TIME '10:30:00' AS a, concat(d, '/', 7) AS b, concat_ws('|', d, 'x') AS c FROM {Days} ORDER BY d",
        $"SELECT s, split_part(s, ' ', 1) AS a, split_part(s, ' ', 2) AS b, split_part(s, 'b', 9) AS c, split_part(s, 'xx', 2) AS d, split_part(s, '.', 3) AS e FROM {Texts} ORDER BY s",
        // Numbers: whole numbers of a decimal and of a double, below, above and towards zero; signs; remainders.
        $"SELECT v, floor(v) AS a, ceil(v) AS b, ceiling(v) AS c, trunc(v) AS d, sign(v) AS e, floor(CAST(v AS DOUBLE)) AS f, ceil(CAST(v AS DOUBLE)) AS g, trunc(CAST(v AS DOUBLE)) AS h, sign(CAST(v AS DOUBLE)) AS i FROM {Numbers} ORDER BY v",
        "SELECT g, o, k, floor(k) AS a, ceil(k) AS b, sign(k - 2) AS c, mod(k, 2) AS d, mod(d, 2) AS e, greatest(k, o, 2) AS f, least(k, o) AS h, greatest(d, k) AS i, least(d, 1.6) AS j FROM t ORDER BY g, o",
        "SELECT v, sqrt(v) AS a, cbrt(v) AS b, exp(v) AS c, ln(v) AS d, log10(v) AS e, log2(v) AS f, log(v) AS g, log(2, v) AS h, power(v, 2) AS i, pow(2, v) AS j, degrees(v) AS k, radians(v) AS l, pi() AS m FROM (VALUES (0.5), (1.0), (4), (NULL)) w(v) ORDER BY v",
        "SELECT v, sin(v) AS a, cos(v) AS b, tan(v) AS c, asin(v / 10) AS d, acos(v / 10) AS e, atan(v) AS f, atan2(v, 2) AS g, sinh(v) AS h, cosh(v) AS i, tanh(v) AS j FROM (VALUES (0.5), (1.0), (4), (NULL), (-2)) w(v) ORDER BY v",
        // Dates: the start of a year, quarter, month, week (Monday) and day, and of an hour, minute and second; fields;
        // boundaries between two days; a month's last day.
        $"SELECT d, date_trunc('year', d) AS a, date_trunc('quarter', d) AS b, date_trunc('month', d) AS c, date_trunc('week', d) AS e, date_trunc('day', d) AS f FROM {Days} ORDER BY d",
        $"SELECT ts, date_trunc('year', ts) AS a, date_trunc('quarter', ts) AS b, date_trunc('month', ts) AS c, date_trunc('week', ts) AS e, date_trunc('day', ts) AS f, date_trunc('hour', ts) AS g, date_trunc('minute', ts) AS h, date_trunc('second', ts) AS i, date_trunc('microsecond', ts) AS j FROM {Days} ORDER BY ts",
        // Buckets of one width: from Monday 2000-01-03, of months from 2000-01-01, or from an origin said, or one moved by an offset.
        $"SELECT ts, time_bucket(INTERVAL '15 minutes', ts) AS a, time_bucket(INTERVAL '7 seconds', ts) AS b, time_bucket('1 day', ts) AS c, time_bucket(INTERVAL '2 days', ts) AS e, time_bucket(INTERVAL '1 week', ts) AS f, time_bucket(INTERVAL '1 day 6 hours', ts) AS g, time_bucket(INTERVAL '1 microsecond', ts) AS h, time_bucket(INTERVAL '3 hours', ts) AS i FROM {Days} ORDER BY ts",
        $"SELECT ts, time_bucket(INTERVAL '1 month', ts) AS a, time_bucket(INTERVAL '3 months', ts) AS b, time_bucket(INTERVAL '1 year', ts) AS c, time_bucket(INTERVAL '5 months', ts) AS e, time_bucket(INTERVAL '7 years', ts) AS f, time_bucket(INTERVAL '3 months', ts, INTERVAL '1 month 2 days') AS g, time_bucket(INTERVAL '1 month', ts, INTERVAL '10 days 5 hours') AS h, time_bucket(INTERVAL '4 months', ts, DATE '2021-03-01') AS i FROM {Days} ORDER BY ts",
        $"SELECT d, time_bucket(INTERVAL '1 day', d) AS a, time_bucket(INTERVAL '2 days', d) AS b, time_bucket(INTERVAL '1 week', d) AS c, time_bucket(INTERVAL '1 month', d) AS e, time_bucket(INTERVAL '5 months', d) AS f, time_bucket(INTERVAL '1 week', d, DATE '2024-01-07') AS g, time_bucket(INTERVAL '1 week', d, INTERVAL '2 days') AS h, time_bucket(INTERVAL '1 month', d, INTERVAL '30 days') AS i, time_bucket(INTERVAL '3 months', d, INTERVAL '-1 month') AS j FROM {Days} ORDER BY d",
        $"SELECT ts, time_bucket(INTERVAL '1 day', ts, INTERVAL '6 hours') AS a, time_bucket(INTERVAL '1 day', ts, INTERVAL '-30 hours') AS b, time_bucket(INTERVAL '1 week', ts, TIMESTAMP '2030-01-06 05:30:00') AS c, time_bucket(INTERVAL '10 minutes', ts, d::TIMESTAMP + INTERVAL '3 minutes') AS e, time_bucket(INTERVAL '1 day', d, TIMESTAMP '2024-03-15 13:47:12') AS f, time_bucket(NULL, ts) AS g, time_bucket(INTERVAL '1 day', ts, NULL::TIMESTAMP) AS h FROM {Days} ORDER BY ts",
        $"SELECT time_bucket(INTERVAL '2 days', ts) AS b, count(*) AS n, min(ts) AS a FROM {Days} GROUP BY 1 ORDER BY 1",
        $"SELECT ts FROM {Days} WHERE ts >= time_bucket(INTERVAL '1 month', TIMESTAMP '2024-02-29 13:00:00') AND d < time_bucket(INTERVAL '1 year', DATE '2025-06-01') ORDER BY ts",
        $"SELECT d, year(d) AS a, quarter(d) AS b, month(ts) AS c, day(d) AS e, dayofmonth(ts) AS f, dayofweek(d) AS g, dayofyear(d) AS h, hour(ts) AS i, minute(ts) AS j, second(ts) AS k FROM {Days} ORDER BY d",
        $"SELECT d, date_part('isodow', d) AS a, date_part('dow', ts) AS b, datepart('quarter', ts) AS c, EXTRACT(QUARTER FROM d) AS e, EXTRACT(DOW FROM d) AS f, EXTRACT(ISODOW FROM ts) AS g, EXTRACT(DOY FROM d) AS h FROM {Days} ORDER BY d",
        $"SELECT d, date_diff('week', d, DATE '2024-03-15') AS a, date_diff('week', DATE '2024-03-17', d) AS b, date_diff('week', d, DATE '2024-03-07') AS c FROM {Days} ORDER BY d",
        $"SELECT d, date_diff('day', d, DATE '2024-03-15') AS a, date_diff('month', d, DATE '2024-03-15') AS c, date_diff('quarter', d, DATE '2024-03-15') AS e, date_diff('year', d, DATE '2024-03-15') AS f, datediff('day', DATE '2024-03-15', d) AS g FROM {Days} ORDER BY d",
        $"SELECT ts, date_diff('hour', ts, TIMESTAMP '2024-03-01 00:30:00') AS a, date_diff('minute', ts, TIMESTAMP '2024-03-01 00:30:00') AS b, date_diff('second', ts, TIMESTAMP '2024-03-01 00:30:00') AS c, date_diff('day', ts, TIMESTAMP '2024-03-01 00:30:00') AS e, date_diff('month', ts, TIMESTAMP '2024-03-01 00:30:00') AS f, date_diff('year', TIMESTAMP '2024-03-01 00:30:00', ts) AS g FROM {Days} ORDER BY ts",
        $"SELECT d, last_day(d) AS a, last_day(ts) AS b FROM {Days} ORDER BY d",
        // Parts are INTEGERs (the engine counts them in 8 or 16 bits): arithmetic on them; a date's time is midnight.
        $"SELECT d, year(d) * 10000 + month(d) * 100 + day(d) AS a, month(d) * day(d) AS b, hour(ts) * 60 + minute(ts) AS c, hour(ts) * minute(ts) * second(ts) AS e, dayofyear(d) * dayofyear(d) AS f, hour(d) AS h, minute(d) AS i, second(d) AS j, date_part('hour', d) AS k, EXTRACT(MINUTE FROM d) AS l FROM {Days} ORDER BY d",
        // Timestamps of nanoseconds (a day of them passes 32 bits many times over), nulls and ties.
        "SELECT ts, v, date_trunc('day', ts) AS a, date_trunc('hour', ts) AS b, date_trunc('second', ts) AS c, date_trunc('month', ts) AS e, date_diff('minute', ts, TIMESTAMP '2020-01-02 00:00:00') AS f, date_diff('day', ts, TIMESTAMP '2020-03-02 00:00:00') AS h, hour(ts) * 100 + minute(ts) AS i, last_day(ts) AS j FROM n ORDER BY ts, v",
        // Whole numbers of decimals of the widest precision, where the nearest whole number has a digit more.
        "SELECT CAST(floor(v) AS VARCHAR) AS a, CAST(ceil(v) AS VARCHAR) AS b, CAST(trunc(v) AS VARCHAR) AS c FROM (VALUES (CAST('999999999999999999999999999999999999.99' AS DECIMAL(38,2))), (CAST('-999999999999999999999999999999999999.99' AS DECIMAL(38,2))), (CAST('1.50' AS DECIMAL(38,2))), (CAST('-1.50' AS DECIMAL(38,2))), (CAST('2.00' AS DECIMAL(38,2)))) w(v) ORDER BY v",
        // Aggregates: the median and quantiles (between two values, or one of them), nulls skipped, no values null; whether
        // every or any condition holds; a value that is not null; conditions counted. Over groups, a table and windows.
        "SELECT g, median(d) AS a, median(x) AS b, median(k) AS c, quantile_cont(o, 0.3) AS e, quantile_disc(o, 0.3) AS f, quantile_cont(d, 0.5) AS h, quantile_disc(d, 0.75) AS i FROM t WHERE x IS NULL OR NOT isnan(x) GROUP BY g ORDER BY g",
        "SELECT median(v) AS a, quantile_cont(v, 0) AS b, quantile_cont(v, 1) AS c, quantile_cont(v, 0.25) AS d, quantile_disc(v, 0.25) AS e, quantile_disc(v, 0.3) AS f, quantile_disc(v, 0.5) AS g, quantile_disc(v, 1) AS h, quantile_disc(v, 0) AS i FROM (VALUES (4), (1), (3), (2), (NULL)) w(v)",
        "SELECT g, bool_and(k > 1) AS a, bool_or(k > 1) AS b, bool_and(o < 3) AS c, bool_or(k IS NULL) AS e, any_value(k) AS f, any_value(s) AS h, count_if(o = 1) AS i, count_if(k IS NULL) AS j FROM t GROUP BY g ORDER BY g",
        "SELECT g, any_value(k) AS a, any_value(d) AS b FROM t WHERE o > 1 GROUP BY g ORDER BY g",
        // Each value once: a deviation, a variance, a median, quantiles, of groups, of some rows and of whole partitions.
        "SELECT g, stddev(DISTINCT k) AS a, var_pop(DISTINCT o) AS b, median(DISTINCT d) AS c, quantile_cont(DISTINCT o, 0.3) AS e, quantile_disc(DISTINCT k, 0.6) AS f, stddev_pop(DISTINCT o % 3) FILTER (WHERE o > 1) AS h FROM t GROUP BY g ORDER BY g",
        "SELECT g, o, var_samp(DISTINCT o % 3) OVER (PARTITION BY g) AS a, median(DISTINCT k) OVER () AS b FROM t ORDER BY g, o",
        "SELECT median(k) AS a, bool_and(k > 5) AS b, bool_or(k > 5) AS c, any_value(k) AS d, quantile_cont(k, 0.5) AS f FROM t WHERE o > 9",
        "SELECT g, o, median(o) OVER (PARTITION BY g) AS a, bool_or(k IS NULL) OVER (PARTITION BY g) AS b, count_if(d > 1) OVER (ORDER BY g, o) AS c, count_if(k = 2) OVER () AS e FROM t ORDER BY g, o",
        // ISO weeks around a year's ends (a year's first days in week 52 or 53 of the year before, its last ones in week 1 of
        // the next), the week's year, and both; decades, centuries and millennia (2000 ends its own); names of days and months.
        $"SELECT d, week(d) AS a, weekofyear(d) AS b, isoyear(d) AS c, yearweek(d) AS e, EXTRACT(WEEK FROM d) AS f, date_part('isoyear', d) AS h, decade(d) AS i, century(d) AS j, millennium(d) AS k, dayname(d) AS l, monthname(d) AS m FROM {Weeks} ORDER BY d",
        $"SELECT ts, week(ts) AS a, isoyear(ts) AS b, yearweek(ts) AS c, century(ts) AS e, dayname(ts) AS f, monthname(ts) AS h, EXTRACT(DECADE FROM ts) AS i, date_part('yearweek', d) AS j, week(d) * 100 + isoyear(d) AS k FROM {Days} ORDER BY ts",
        // The seconds since 1970 with their fraction, also before it; the milliseconds and microseconds of a minute, its
        // seconds included; a date's are those of its midnight.
        $"SELECT ts, epoch(ts) AS a, epoch(d) AS b, EXTRACT(EPOCH FROM ts) AS c, millisecond(ts) AS e, microsecond(ts) AS f, date_part('millisecond', d) AS h, microsecond(d) AS i, epoch_ms(ts) AS j, epoch_ms(d) AS k, millisecond(ts) + microsecond(ts) AS l FROM {Days} ORDER BY ts",
        "SELECT ts, v, epoch(ts) AS a, epoch_ms(ts::TIMESTAMP) AS b, millisecond(ts) AS c, week(ts) AS e, dayname(ts) AS f FROM n ORDER BY ts, v",
        // Other names of functions; a text's bits; the cotangent; whether a number is infinite, or neither that nor NaN.
        $"SELECT s, lcase(s) AS a, ucase(s) AS b, prefix(s, 'xx') AS c, suffix(s, 'c') AS e, bit_length(s) AS f FROM {Texts} ORDER BY s",
        "SELECT f, i, isinf(f) AS a, isfinite(f) AS b, isinf(i) AS c, isfinite(v) AS e FROM num ORDER BY v",
        "SELECT v, cot(v) AS a, cot(CAST(v AS DOUBLE)) AS b, cot(CAST(v * 2 AS INTEGER)) AS c FROM (VALUES (0.5), (1.0), (-2), (NULL), (4)) w(v) ORDER BY v",
        // Distinct values counted, nulls not: exactly.
        "SELECT g, approx_count_distinct(k) AS a, approx_count_distinct(s) AS b, approx_count_distinct(o) AS c, approx_count_distinct(k) FILTER (WHERE o > 1) AS e FROM t GROUP BY g ORDER BY g",
        "SELECT approx_count_distinct(g) AS a, approx_count_distinct(k) AS b FROM t WHERE o > 9",
        "SELECT g, o, approx_count_distinct(k) OVER (PARTITION BY g) AS a, approx_count_distinct(s) OVER () AS b, count(DISTINCT k) OVER (PARTITION BY g) AS c FROM t ORDER BY g, o",
        // Years before year 1, which a file may hold: the century and millennium before the first are -1, weeks count away from zero.
        "SELECT century(d) AS a, millennium(d) AS b, decade(d) AS c, yearweek(d) AS e, week(d) AS f, isoyear(d) AS h, year(d) AS i FROM bc ORDER BY i",
        // Windows: n buckets as even as they go (more buckets than rows, one bucket), the share of rows before a row and up
        // to it with its peers; keys with ties and nulls, in both directions; partitions of one row.
        "SELECT g, o, ntile(2) OVER (ORDER BY g, o) AS a, ntile(4) OVER (ORDER BY g DESC, o) AS b, ntile(1) OVER (ORDER BY o) AS c, ntile(9) OVER (ORDER BY g, o) AS d, ntile(2) OVER (PARTITION BY g ORDER BY o) AS e, ntile(3) OVER (PARTITION BY o ORDER BY g DESC) AS f FROM t ORDER BY g, o",
        "SELECT g, o, percent_rank() OVER (ORDER BY k) AS a, cume_dist() OVER (ORDER BY k) AS b, percent_rank() OVER (PARTITION BY g ORDER BY k DESC, o) AS c, cume_dist() OVER (PARTITION BY g ORDER BY d DESC) AS d, percent_rank() OVER (PARTITION BY g, o ORDER BY k) AS e, cume_dist() OVER (ORDER BY g) AS f FROM t ORDER BY g, o",
    ];

    /// <summary>
    /// Lists (table arrays: a of INTEGER, s of VARCHAR, d of DECIMAL(7,2), a number i; NULL and empty lists, NULL items):
    /// written out, read by an item's number and by slices, their functions, a group's values as a list.
    /// </summary>
    public static TheoryData<string> Arrays =>
    [
        // An item by its number from 1 (none at 0 and past the end), by a column's number; element_at; the count of items.
        "SELECT id, a[1] AS a, a[2] AS b, a[0] AS c, a[9] AS e, a[i] AS f, s[1] AS h, d[2] AS j, a[i + 1] AS k, len(a) AS l, array_length(s) AS m, len(d) AS n FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE a[1] > 3 OR s[2] IS NULL AND len(s) > 1 ORDER BY id",
        // Slices, both ends in: bounds left out, past the list, a first one behind the last, columns as bounds, NULL bounds.
        "SELECT id, a[1:2] AS a, a[2:] AS b, a[:2] AS c, a[2:9] AS e, a[3:2] AS f, a[i:3] AS h, a[2:i] AS j, s[1:1] AS k, list_slice(a, 2, 3) AS l, array_slice(d, 1, 2) AS m, a[0:2] AS n, a[NULL:2] AS o, a[i - 2:2] AS p, a[i - 1:i] AS q, a[1:NULLIF(i, 2)] AS r, a[NULLIF(i, 3):2] AS t, CAST(a AS INTEGER[]) AS u, len(a::INTEGER[]) AS v FROM arrays ORDER BY id",
        // Lists written out: of literals and columns, typed by a cast, empty; compared with a column.
        "SELECT id, [1, 2, 3] AS a, ARRAY[i, id, NULL] AS b, ['x', NULL] AS c, [1.5, 2] AS e, CAST([] AS INTEGER[]) AS f, [1, 2]::BIGINT[] AS h, CAST(['1', ' 2 '] AS INTEGER[]) AS j, ARRAY[DATE '2024-02-29'] AS k, len([id, i]) AS l, [id, i][2] AS m FROM arrays ORDER BY id",
        "SELECT id, a = [5] AS a, a = [3, 1, 2] AS b, a = CAST([] AS INTEGER[]) AS c, s = ['b', 'a'] AS e, [id] = [1] AS f FROM arrays ORDER BY id",
        // Whether a list holds a value: NULL items beside it, a NULL value, a NULL list, an empty one.
        "SELECT id, list_contains(a, 4) AS a, array_contains(a, i) AS b, list_has(s, 'x') AS c, list_contains(a, NULL) AS e, list_contains(a, nullif(id, id)) AS j, NOT list_contains(a, nullif(i, 0)) AS k, list_contains(d, 2.25) AS f, list_contains([1, 2], id) AS h FROM arrays ORDER BY id",
        // Items the other way around, in order (no NULL item: DuckDB puts it last), each once (compared in order: DuckDB's are in none).
        "SELECT id, list_reverse(a) AS a, array_reverse(s) AS b, list_reverse(d) AS c FROM arrays ORDER BY id",
        "SELECT id, list_sort(a) AS a, list_reverse_sort(a) AS b, array_sort(s) AS c, list_sort(d) AS e, list_sort(list_distinct(a)) AS f, list_sort(array_distinct(s)) AS h FROM arrays WHERE id IN (1, 4) OR id = 3 ORDER BY id",
        // The least and greatest item, the sum and the mean: NULL items passed over, none NULL.
        "SELECT id, list_min(a) AS a, list_max(a) AS b, list_sum(a) AS c, list_avg(a) AS e, list_min(s) AS f, list_max(s) AS h, list_sum(d) AS j, list_min(d) AS l, list_sum([1.5, 2.5]) AS m, list_sum([id, i]) AS n, list_avg([id, i]) AS o, list_sum([CAST(id AS DOUBLE), 0.5]) AS p, list_sum([CAST(id AS BIGINT), 9000000000]) AS q FROM arrays ORDER BY id",
        // A group's values as a list, NULL ones too; no rows: NULL.
        "SELECT g, list_sort(array_agg(o)) AS a, len(array_agg(k)) AS b, len(list(s)) AS c, list_sum(array_agg(k)) AS e, list_max(array_agg(d)) AS f FROM t GROUP BY g ORDER BY g",
        "SELECT array_agg(o) AS a, list(s) AS b FROM t WHERE o > 9",
        // Of the rows a condition holds for (not those it is false or NULL for): a group with none of them NULL; beside other aggregates.
        "SELECT g, array_agg(o) FILTER (WHERE k IS NOT NULL) AS a, list(s) FILTER (WHERE o > 1) AS b, array_agg(k) FILTER (WHERE k > 1) AS c, array_agg(d) FILTER (WHERE o > 5) AS e, count(*) AS n, sum(o) FILTER (WHERE k > 1) AS f, array_agg(o) AS h FROM t GROUP BY g ORDER BY g",
        // (A condition that is NULL keeps no row, whatever lies under the NULL: NOT of one, a comparison with one.)
        "SELECT g, array_agg(o) FILTER (WHERE NOT (k > 1)) AS a, array_agg(o) FILTER (WHERE NOT (k IS NULL OR k > 1) IS NOT FALSE) AS b, list(o) FILTER (WHERE (k > 1) IS NOT TRUE) AS c, array_agg(o) FILTER (WHERE NOT (d < 2 AND k = 2)) AS e FROM t GROUP BY g ORDER BY g",
        "SELECT array_agg(g) FILTER (WHERE x > 1.5) AS a, array_agg(s) FILTER (WHERE g = 9) AS b, len(array_agg(o) FILTER (WHERE s LIKE 'a%')) AS c FROM t",
        "SELECT g, array_to_string(array_agg(s) FILTER (WHERE o < 3), '+') AS a, list_sum(array_agg(o) FILTER (WHERE o <> 2)) AS b FROM t GROUP BY g ORDER BY g",
        // In the order written inside the call: a NULL key where the query's ORDER BY has it (first upwards, last downwards) or where it is told,
        // several keys, a key that is computed, NaN the largest; rows that tie in every key told apart by a last one.
        "SELECT g, array_agg(o ORDER BY k) AS a, array_agg(o ORDER BY k DESC) AS b, array_agg(o ORDER BY k NULLS LAST, o DESC) AS c, array_agg(k ORDER BY k) AS d, array_agg(s ORDER BY x DESC, s) AS e, list(o ORDER BY x) AS f FROM t GROUP BY g ORDER BY g",
        "SELECT array_agg(o ORDER BY g DESC, o) AS a, array_agg(s ORDER BY length(s), s DESC) AS b, array_agg(g ORDER BY d DESC NULLS FIRST, g) AS c, len(array_agg(o ORDER BY 1)) AS e FROM t",
        // Of the rows a condition holds for, in an order; beside an aggregate the order changes nothing of; over no rows NULL.
        "SELECT g, sum(o ORDER BY k) AS a, array_agg(o ORDER BY k DESC) FILTER (WHERE o <> 2) AS b, array_agg(s ORDER BY o DESC) FILTER (WHERE k IS NULL) AS c, count(*) AS n FROM t GROUP BY g ORDER BY g",
        "SELECT array_agg(o ORDER BY k) AS a, array_agg(DISTINCT o) AS b, string_agg(s, ',' ORDER BY s) AS c, array_agg(DISTINCT o ORDER BY o) FILTER (WHERE o < 0) AS e FROM t WHERE o > 9",
        // One value of a group in an order: the first that is not NULL (any_value with ORDER BY inside the call, also of the rows a
        // condition holds for); the value of the row whose key is the least or the greatest (arg_min, arg_max, min_by, max_by),
        // rows without a key or without a value passed over, a NaN key the greatest; over no rows, or none with a key, NULL.
        "SELECT g, any_value(o ORDER BY k, o) AS a, any_value(s ORDER BY o DESC) AS b, any_value(k ORDER BY x DESC NULLS LAST, o) AS c, any_value(o ORDER BY o DESC) FILTER (WHERE k > 1) AS e, any_value(d ORDER BY o) AS f FROM t GROUP BY g ORDER BY g",
        "SELECT g, arg_min(s, o) AS a, arg_max(s, o) AS b, min_by(o, x) AS c, max_by(o, x) AS e, arg_min(o, d) AS f, arg_max(k, o) AS h, arg_min(o, k) FILTER (WHERE o > 1) AS i, arg_max(o, s) AS j FROM t GROUP BY g ORDER BY g",
        "SELECT any_value(o ORDER BY g DESC, o) AS a, arg_max(s, g * 10 + o) AS b, arg_min(s, x) AS c, arg_max(s, x) AS e FROM t",
        "SELECT any_value(o ORDER BY k) AS a, arg_min(o, k) AS b, max_by(s, o) AS c FROM t WHERE o > 9",
        // Each value once, NULL too: in the order of the argument itself, or in none (counted, or sorted where no item is NULL).
        "SELECT g, array_agg(DISTINCT k ORDER BY k DESC) AS a, array_agg(DISTINCT g ORDER BY g) AS b, len(array_agg(DISTINCT k)) AS c, list_sort(list(DISTINCT o)) AS e FROM t GROUP BY g ORDER BY g",
        "SELECT array_agg(DISTINCT o ORDER BY o DESC) AS a, array_agg(DISTINCT k ORDER BY k NULLS LAST) AS b, array_agg(DISTINCT k) FILTER (WHERE k > 5) AS c, array_agg(DISTINCT g ORDER BY g) FILTER (WHERE o < 3) AS e, list_sort(array_agg(DISTINCT g)) AS f FROM t",
        // Texts joined in an order, each once, of the rows a condition holds for; a NULL text is passed over wherever its key puts it.
        "SELECT g, string_agg(s, ',' ORDER BY s DESC) AS a, string_agg(DISTINCT s, ',' ORDER BY s) AS b, string_agg(s, '+' ORDER BY o DESC) FILTER (WHERE o < 3) AS c, listagg(s, '' ORDER BY k NULLS LAST, s) AS e FROM t GROUP BY g ORDER BY g",
        "SELECT string_agg(DISTINCT CAST(g AS VARCHAR), '|' ORDER BY CAST(g AS VARCHAR) DESC) AS a, string_agg(label, '/' ORDER BY u.k DESC, label) AS b, string_agg(DISTINCT label, ',' ORDER BY label) FILTER (WHERE u.k = 2) AS c, string_agg(label, ',') FILTER (WHERE u.k > 7) AS e FROM t, u WHERE t.o = 1",
        // A condition that asks a subquery, as under another aggregate.
        "SELECT g, array_agg(o) FILTER (WHERE k IN (SELECT k FROM u)) AS a, sum(o) FILTER (WHERE k IN (SELECT k FROM u)) AS b, array_agg(o ORDER BY o DESC) FILTER (WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)) AS c FROM t GROUP BY g ORDER BY g",
        "SELECT array_agg(o) FILTER (WHERE k IN (SELECT k FROM u)) AS a, string_agg(s, ',' ORDER BY s) FILTER (WHERE k NOT IN (SELECT k FROM u WHERE k IS NOT NULL)) AS b FROM t",
        // Lists one behind another: a column's and one written out, three of them, with an empty and a NULL one (NULL).
        "SELECT id, a || [7, 8] AS a, [0] || a AS b, a || a AS c, s || ['z'] AS f, a || NULL AS j, a || CAST([] AS INTEGER[]) AS k, len(a || [i]) AS l FROM arrays ORDER BY id",
        "SELECT id, list_concat(a, [id], a) AS a, array_concat(d, d) AS b, list_cat(s, s) AS c, array_cat([id], [i]) AS e FROM arrays WHERE id <> 3 ORDER BY id",
        "SELECT g, list_sort(array_agg(o) || [9]) AS a FROM t GROUP BY g ORDER BY g",
        // What is worked out for each item: values, conditions (a NULL one leaves the item out), one inside another, of a group's list, named as a column is.
        "SELECT id, list_transform(a, x -> x * 2 + 1) AS a, list_filter(a, x -> x > 1) AS b, list_transform(s, t -> upper(t)) AS c, list_filter(d, (v) -> v >= 1.5) AS e, list_transform(a, x -> x IS NULL) AS f, array_transform(a, id -> id + 1) AS h FROM arrays ORDER BY id",
        "SELECT id, len(list_filter(a, x -> x % 2 = 1)) AS a, list_sum(list_transform(a, x -> CASE WHEN x > 2 THEN x ELSE 0 END)) AS b, list_transform(list_filter(a, x -> x IS NOT NULL), y -> y * y) AS c, list_filter(s, x -> x <> 'x')[1] AS e FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE list_contains(list_transform(a, x -> x > 2), true) ORDER BY id",
        // The row's columns beside the item: of the row the list is of, hidden by an item of their name; within a function of an item too.
        "SELECT id, list_transform(a, x -> x * 10 + id) AS a, list_filter(a, x -> x > id - 2) AS b, list_transform(s, t -> t || '-' || CAST(id AS VARCHAR)) AS c, list_transform(a, id -> id + arrays.id) AS e, list_transform(a, x -> len(a)) AS f FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE list_contains(list_transform(a, x -> x = id), true) ORDER BY id",
        "SELECT id, list_transform(a, x -> len(list_filter([1, 2, 3], y -> y < id))) AS a FROM arrays ORDER BY id",
        "SELECT x.id, list_filter(x.a, v -> v < y.id) AS a FROM arrays x JOIN arrays y ON x.id = y.id + 1 ORDER BY 1",
        // A group's key and its aggregates, each a value of the row.
        "SELECT g, list_transform(array_agg(o ORDER BY o), x -> x - min(o) + g) AS a, list_filter(array_agg(o ORDER BY o), x -> x >= avg(o)) AS b FROM t GROUP BY g ORDER BY g",
        "SELECT list_transform(array_agg(o ORDER BY o), x -> max(o) - x) AS a FROM t",
        "SELECT g, list_transform(array_agg(o ORDER BY o), x -> x * 10) AS a, list_filter(array_agg(k ORDER BY k), x -> x > 5) AS b FROM t GROUP BY g ORDER BY g",
        "SELECT id, list_transform(a, lambda x: x + 1) AS a, CASE WHEN id > 2 THEN list_filter(a, lambda x: x < 3) END AS b FROM arrays ORDER BY id",
        // Lists chosen among: a column's, one written out, one made, NULL ones.
        "SELECT id, CASE WHEN id > 2 THEN a ELSE [0, id] END AS a, coalesce(a, [i], [9]) AS b, CASE WHEN id = 1 THEN list_reverse(a) WHEN id = 2 THEN a[2:] WHEN id = 4 THEN NULL ELSE a || [7] END AS c, coalesce(s, ['none']) AS e, CASE WHEN a[1] > 1 THEN d ELSE d[1:1] END AS f FROM arrays ORDER BY id",
        // Lists whose items are lists: written out (a NULL and an empty one among them), of a column's, one behind another, made of a group's.
        "SELECT id, [a, [id], NULL] AS a, [s, ['z']] AS b, [[a], [[7], a]] AS c, [d, d[1:1]][2] AS e, [a, [i]][1] AS f, len([a, a, a]) AS h FROM arrays ORDER BY id",
        "SELECT id, [a] || [[id], NULL] AS a, list_concat([s], [['z'], s]) AS b, [a] || CAST([] AS INTEGER[][]) AS c, CAST([[1, 2], [], NULL] AS BIGINT[][]) AS e, CAST([[1.5], [2.5]] AS DECIMAL(7, 2)[][]) || [d] AS f FROM arrays WHERE id <> 3 ORDER BY id",
        // Lists of items of two types meet where their items do; one written without a value is of the type beside it.
        "SELECT id, [d, [1.23456], NULL] AS a, [[[id * 0.5]], [[0.125]]] AS b, [d] || [[0.0625]] AS c, [a, d] AS e, a || [2.5] AS f, coalesce(a, [0.5]) AS h, CASE WHEN id > 2 THEN d ELSE a END AS j FROM arrays ORDER BY id",
        "SELECT id, [[1], []] AS a, [[], [id], [NULL]] AS b, [a, []] AS c, a || [] AS e, [] || s AS f, list_concat(coalesce(d, []), [], [1]) AS h, coalesce(a, []) AS j, CASE WHEN id > 2 THEN a ELSE [] END AS k FROM arrays ORDER BY id",
        "SELECT id, len([[[1], []], [[]], []]) AS a, [[[1], []], [[]], []][2] AS b, CASE WHEN id = 1 THEN [] WHEN id = 2 THEN [NULL] WHEN id = 3 THEN [0.5] ELSE a END AS c FROM arrays ORDER BY id",
        "SELECT id, a = [1, 2] AS a, a <> [1.0, 2.0] AS b, [a, [1]] = [[1], [1]] AS c, s = ['x', 'y'] AS e FROM arrays ORDER BY id",
        "SELECT id, a FROM (SELECT id, a FROM arrays UNION ALL SELECT id, d FROM arrays UNION ALL SELECT 9, [0.5]) x ORDER BY id, len(a), a[1]",
        // Lists cast, item by item.
        "SELECT id, CAST(a AS BIGINT[]) AS a, CAST(d AS DOUBLE[]) AS b, CAST(a AS VARCHAR[]) AS c, CAST(d AS INTEGER[]) AS e, TRY_CAST(s AS INTEGER[]) AS f, CAST([a, [i]] AS DECIMAL(9, 1)[][]) AS h FROM arrays ORDER BY id",
        // Floating values as integers, rounded (no halves here: DuckDB rounds them to even), items of lists and columns; beyond the type, and NaN, null where asked.
        "SELECT id, list_transform(d, x -> CAST(x AS INTEGER)) AS a, CAST(d AS BIGINT[]) AS b, list_transform(f, x -> CAST(x + 0.01 AS SMALLINT)) AS c, CAST(d[1] AS INTEGER) AS e, CAST(d[1] * 1e9 AS BIGINT) AS h FROM vectors WHERE id <> 8 ORDER BY id",
        "SELECT id, TRY_CAST(d AS INTEGER[]) AS a, list_transform(d, x -> TRY_CAST(x * 100 AS TINYINT)) AS b, TRY_CAST(d[1] * 1e10 AS INTEGER) AS c, TRY_CAST(f[1] * 1e30 AS BIGINT) AS e, TRY_CAST(id * 100 AS TINYINT) AS h, TRY_CAST(id * 30.25 AS TINYINT) AS j FROM vectors ORDER BY id",
        // The least and the greatest of floating items (NaN above every number), sums of narrow ones, the mean of decimals.
        "SELECT id, list_min(d) AS a, list_max(d) AS b, list_min(f) AS c, list_max(f) AS e, list_max([d[1], NULL]) AS h, list_max([]::DOUBLE[]) AS j, list_max(NULL::REAL[]) AS k, list_min(['NaN'::DOUBLE, NULL]) AS l FROM vectors ORDER BY id",
        "SELECT id, list_sum(f) AS a, list_sum(CAST(a AS SMALLINT[])) AS b, list_sum([id::TINYINT, 100::TINYINT, 100::TINYINT]) AS c, list_sum([]::REAL[]) AS h, list_sum([NULL]::SMALLINT[]) AS j FROM (SELECT v.id, f, a FROM vectors v LEFT JOIN arrays r ON v.id = r.id) x ORDER BY id",
        "SELECT id, CAST(list_avg(d) AS DECIMAL(9, 3)) AS a, CAST(list_avg([1.5, 2.25, id]) AS DECIMAL(9, 3)) AS b, list_avg([]::DECIMAL(5, 2)[]) AS c FROM arrays ORDER BY id",
        // Lists of a fixed size: written out, from lists that have it, read as lists.
        "SELECT id, CAST([id, i] AS INTEGER[2]) AS a, CAST([1.5, 0.25, 2] AS DOUBLE[3]) AS b, TRY_CAST(a AS INTEGER[2]) AS c, TRY_CAST(a AS BIGINT[3]) AS e, CAST(CAST([id, 1] AS INTEGER[2]) AS INTEGER[]) AS h FROM arrays ORDER BY id",
        "SELECT id, len(v) AS a, v[2] AS b, list_transform(v, x -> x + 1) AS c, list_filter(v, x -> x > 2) AS e, list_reverse(v) AS f, list_sum(v) AS h, list_contains(v, 3) AS j, v || [7] AS k, v[1:1] AS l, list_max(v) AS m FROM (SELECT id, CAST([id, i] AS INTEGER[2]) AS v FROM arrays) x ORDER BY id",
        "SELECT id, CAST([[id, 1], [i, 2], NULL] AS INTEGER[2][3]) AS a, CAST([[id, 1], [i, 2], NULL] AS INTEGER[2][3])[2] AS b, [CAST([id] AS INTEGER[1]), CAST([i] AS INTEGER[1])] AS c FROM arrays ORDER BY id",
        "SELECT v[1] AS a, count(*) AS n FROM (SELECT CAST([o, 1] AS INTEGER[2]) AS v FROM t) x GROUP BY v ORDER BY a",
        "SELECT x.v AS a, y.id AS b FROM (SELECT CAST([id, 1] AS INTEGER[2]) AS v FROM arrays) x JOIN (SELECT id, CAST([id, 1] AS INTEGER[2]) AS v FROM arrays) y ON x.v = y.v ORDER BY b",
        "SELECT id, list_transform([a, [i]], x -> len(x)) AS a, list_filter([a, [i], [id]], x -> x[1] > 1) AS b, list_transform(a, x -> [x, id]) AS c FROM arrays ORDER BY id",
        "SELECT g, [array_agg(o ORDER BY o), [g]] AS a, len(array_agg([o, k])) AS b FROM t GROUP BY g ORDER BY g",
        // Texts joined: a list's (NULL items left out, with their separators), a group's (no text that is not NULL: NULL).
        "SELECT id, array_to_string(s, '-') AS a, array_to_string(s, '') AS b, array_to_string(list_reverse(s), ', ') AS c, array_to_string(['x', NULL, 'y', NULL], '+') AS e FROM arrays WHERE id <> 6 ORDER BY id",
        "SELECT g, string_agg(s, '-') AS a, string_agg(s) AS b, listagg(s, '') AS c, string_agg(s, ', ') FILTER (WHERE o > 1) AS e, string_agg(CAST(k AS VARCHAR), '/') AS f FROM t GROUP BY g ORDER BY g",
        "SELECT string_agg(s, ',') AS a, string_agg(label, '|') AS b FROM t LEFT JOIN u ON u.k = t.k WHERE o > 9",
        "SELECT id, string_agg(x, '+') AS a FROM arrays LEFT JOIN UNNEST(s) u(x) ON TRUE WHERE id IN (2, 3, 4, 6) GROUP BY id ORDER BY id",
        // UNNEST: a row for each item of a row's list (none for an empty or a NULL list; with LEFT JOIN ... ON TRUE the row stays),
        // of a list written out, alone; filtered, grouped and joined on.
        "SELECT id, x FROM arrays, UNNEST(a) u(x) ORDER BY id, x",
        "SELECT id, u.x, len(a) AS n FROM arrays CROSS JOIN UNNEST(s) AS u(x) WHERE id <> 5 ORDER BY id, x",
        "SELECT id, x FROM arrays LEFT JOIN UNNEST(a) u(x) ON TRUE ORDER BY id, x",
        "SELECT x FROM UNNEST([3, 1, 2]) u(x) ORDER BY x",
        "SELECT id, sum(x) AS total, count(*) AS n, count(x) AS m FROM arrays, UNNEST(d) u(x) GROUP BY id ORDER BY id",
        "SELECT id, item, t.s FROM arrays, UNNEST(a) u(item) JOIN t ON t.o = item AND t.g = 1 WHERE item > 1 ORDER BY id, item",
        "SELECT id, x + i AS y FROM arrays, UNNEST([id, i, 7]) u(x) WHERE id < 3 ORDER BY id, y",
        "SELECT g, list_sort(array_agg(x)) AS xs FROM (SELECT id % 2 AS g, x FROM arrays, UNNEST(a) u(x)) v GROUP BY g ORDER BY g",
        // What reads the rows alone filters and joins them before their lists are taken apart; what reads the items, after.
        "SELECT r.id, t.s, v FROM arrays r, t, UNNEST(r.a) u(v) WHERE r.id = t.o AND t.g < 3 AND v > 1 ORDER BY 1, 2, 3",
        "SELECT r.id, t.s, v FROM arrays r JOIN t ON t.o = r.id LEFT JOIN UNNEST(r.a) u(v) ON TRUE WHERE t.g = 1 AND (v IS NULL OR v <> 1) ORDER BY 1, 2, 3",
        "SELECT r.id, x, y FROM arrays r, UNNEST(r.a) u(x), UNNEST(r.s) w(y) WHERE x > r.id AND r.id <> 2 AND y <> '' ORDER BY 1, 2, 3",
        "SELECT r.id, x, u.label FROM arrays r, UNNEST(r.a) v(x), u WHERE u.k = r.id AND x = u.k + 1 ORDER BY 1, 2, 3",
        "SELECT r.id, v, t.s FROM arrays r CROSS JOIN UNNEST(r.a) u(v) LEFT JOIN t ON t.o = v AND t.g = 1 WHERE r.id IN (SELECT o FROM t) ORDER BY 1, 2, 3",
        // A list of the query around: its items are read for each of its rows.
        ..OfTheRowAround,
        ..InSelect,
        ..OfTwoLists,
        ..OfTheMostFrequent,
    ];

    // Lists of lists flattened, and what two lists share (a NULL item is one here, DuckDB is of two minds: ItemsTwoListsShare).
    private static readonly string[] OfTwoLists =
    [
        "SELECT id, flatten([a, [id], NULL, a]) AS a, flatten(CASE WHEN id <> 4 THEN [s, []] END) AS b, flatten(flatten([[a], [[7]]])) AS c, len(flatten([a, a])) AS e FROM arrays ORDER BY id",
        "SELECT g, flatten(array_agg([o, k] ORDER BY o)) AS a FROM t GROUP BY g ORDER BY g",
        "SELECT flatten([[CAST([1, 2] AS INTEGER[2])], [CAST([3, 4] AS INTEGER[2])]]) AS a",
        "SELECT id, list_sort(list_intersect(a, [1, 3, 5, 3, id])) AS a, list_has_any(a, [1, 5]) AS b, array_has_all(a, [1, 3]) AS c, list_has_all(a, CAST([] AS INTEGER[])) AS e, a && [id] AS f FROM arrays WHERE id < 5 ORDER BY id",
        "SELECT id, [1, 2, 3] @> [id] AS a, [id, 2] <@ [1, 2] AS b, [id] && [2.0, 3.5] AS c, NOT [id] && [4] AND id < 6 AS e FROM arrays ORDER BY id",
        "SELECT id, list_has_any(s, ['a', 'zz']) AS a, list_sort(list_intersect(s, ['b', 'a', 'a much longer text than twelve bytes'])) AS b, s @> ['a'] AS c FROM arrays WHERE id NOT IN (2, 6) ORDER BY id",
        "SELECT id FROM arrays WHERE id < 5 AND a && [5, 2] ORDER BY id",
    ];

    // mode: the value that comes most often; of several as often the least here (DuckDB: the first met, so the order is written there).
    private static readonly string[] OfTheMostFrequent =
    [
        "SELECT g, mode(k ORDER BY k) AS a, mode(s ORDER BY s DESC) AS b, mode(d ORDER BY d) AS c, mode(x ORDER BY x) AS e FROM t GROUP BY g ORDER BY g",
        "SELECT mode(g ORDER BY g) AS a, mode(k ORDER BY k) AS b, mode(o) AS c, mode() WITHIN GROUP (ORDER BY g DESC) AS e, mode(g > 2) AS f FROM t",
        "SELECT mode(o) AS a, mode(k) FILTER (WHERE k > 1) AS b FROM t WHERE o > 99",
        "SELECT g, mode(k ORDER BY k) FILTER (WHERE o < 3) AS a, mode(CASE WHEN o > 1 THEN DATE '2024-01-02' ELSE DATE '2024-01-01' END ORDER BY CASE WHEN o > 1 THEN DATE '2024-01-02' ELSE DATE '2024-01-01' END) AS b FROM t GROUP BY g ORDER BY g",
        "SELECT id, list_mode([id, 7, id, NULL, NULL, NULL]) AS a, list_mode(CAST(a AS INTEGER[])[2:2]) AS b FROM arrays ORDER BY id",
        "SELECT g, o, mode(k ORDER BY k) OVER (PARTITION BY g) AS a FROM t ORDER BY g, o",
        "SELECT id, (SELECT mode(x ORDER BY x) FROM UNNEST(a) u(x)) AS m FROM arrays ORDER BY id",
    ];

    // UNNEST in SELECT: the row for each item, worked on in the expression it stands in; behind groups, windows and QUALIFY, before DISTINCT, ORDER BY and LIMIT.
    private static readonly string[] InSelect =
    [
        "SELECT id, unnest(a) AS x FROM arrays ORDER BY id, x",
        "SELECT unnest([3, 1, 2]) AS x ORDER BY x DESC LIMIT 2",
        "SELECT id, unnest(a) + id AS x, CASE WHEN id = 1 THEN unnest(a) ELSE 0 END AS y FROM arrays WHERE id <> 2 ORDER BY id, x",
        "SELECT g, unnest(array_agg(o ORDER BY o)) AS x, count(*) AS n FROM t GROUP BY g HAVING count(*) > 1 ORDER BY g, x",
        "SELECT max(o) AS m, unnest(array_agg(o ORDER BY o)) AS x FROM t ORDER BY x",
        "SELECT unnest(a) AS x, count(*) AS n FROM arrays GROUP BY a ORDER BY x, n",
        "SELECT id, unnest(a) AS x, count(*) OVER () AS n, row_number() OVER (ORDER BY id DESC) AS r FROM arrays ORDER BY id, x",
        "SELECT id, unnest(a) AS x, row_number() OVER (ORDER BY id DESC) AS r FROM arrays QUALIFY r > 2 AND id <> 3 ORDER BY id, x",
        "SELECT DISTINCT unnest(s) AS x FROM arrays ORDER BY x",
        "SELECT id FROM arrays ORDER BY unnest(a), id",
        "SELECT id, unnest(a) AS x FROM arrays ORDER BY unnest(a) DESC, id LIMIT 3",
        "SELECT id, x FROM (SELECT id, unnest(a) AS x FROM arrays) q WHERE id < 6 AND x > 1 ORDER BY id, x",
        "SELECT unnest(items).name AS a, unnest(items).qty * 2 AS b, id FROM structs ORDER BY id, a, b",
        "SELECT unnest(a) AS x FROM arrays UNION ALL SELECT unnest([7]) ORDER BY x",
        "SELECT id, 4 IN (SELECT unnest(a)) AS b FROM arrays ORDER BY id",
        "SELECT id, (SELECT max(x) FROM (SELECT unnest(a) AS x) q) AS m FROM arrays ORDER BY id",
        "SELECT unnest(a) IN (SELECT o FROM t) AS b, id FROM arrays ORDER BY id, b",
        "SELECT unnest([[id], a])[1] AS x, id FROM arrays ORDER BY id, x",
        "SELECT unnest(a) AS x, (SELECT count(*) FROM t WHERE t.o = arrays.id) AS n, id FROM arrays ORDER BY id, x",
        "SELECT i, unnest(a) AS x, * FROM (SELECT id, i, a FROM arrays) q ORDER BY id, x",
        "SELECT DISTINCT unnest(s) AS x FROM arrays QUALIFY row_number() OVER (ORDER BY id) < 3 ORDER BY x",
        "SELECT g, unnest(array_agg(o ORDER BY o)) AS x, rank() OVER (ORDER BY count(*) DESC) AS r, sum(count(*)) OVER () AS n FROM t GROUP BY g ORDER BY g, x",
        "SELECT id, unnest(CAST([id, i] AS INTEGER[2])) AS x FROM arrays ORDER BY id, x",
    ];

    private static readonly string[] OfTheRowAround =
    [
        "SELECT id, (SELECT sum(x) FROM UNNEST(a) u(x)) AS t, (SELECT count(*) FROM UNNEST(arrays.s) u(x) WHERE x <> '') AS n FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE EXISTS (SELECT 1 FROM UNNEST(a) u(x) WHERE x > arrays.id) ORDER BY id",
        "SELECT id FROM arrays WHERE NOT EXISTS (SELECT 1 FROM UNNEST(a) u(x) WHERE x > 3) ORDER BY id",
        "SELECT id, 4 IN (SELECT x FROM UNNEST(a) u(x)) AS b FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE 1 NOT IN (SELECT x FROM UNNEST(a) u(x)) ORDER BY id",
        "SELECT id, (SELECT max(t.s) FROM UNNEST(a) u(v) JOIN t ON t.o = v) AS m FROM arrays ORDER BY id",
        "SELECT id, (SELECT sum(x) FROM UNNEST([id, i, 7]) u(x)) AS t FROM arrays ORDER BY id",
        "SELECT id, q.t FROM arrays, LATERAL (SELECT sum(x) AS t FROM UNNEST(a) u(x) WHERE x < 4) q ORDER BY id",
        "SELECT id, q.x FROM arrays, LATERAL (SELECT x FROM UNNEST(a) u(x) ORDER BY x DESC LIMIT 1) q ORDER BY id",
        "SELECT x.id, (SELECT count(*) FROM arrays y, UNNEST(x.a) u(v) WHERE v = y.id) AS n FROM arrays x ORDER BY 1",
        "SELECT id, (SELECT sum(x.qty) FROM UNNEST(items) u(x)) AS n FROM structs ORDER BY id",
        "SELECT id, (SELECT count(*) FROM UNNEST(map_keys(m)) u(k) WHERE k <> 'a') AS n FROM maps ORDER BY id",
    ];

    /// <summary>Forms of SQL beyond TPC-DS's.</summary>
    public static TheoryData<string> Syntax =>
    [
        // x::type is CAST(x AS type): it binds tighter than a sign and than arithmetic, and takes type parameters.
        "SELECT v, v::INTEGER AS a, v::DECIMAL(7,3) AS b, -v::INTEGER AS c, (v + 0.5)::BIGINT AS d, v::DOUBLE / 2 AS e, '2024-02-29'::DATE AS f, v::INTEGER::VARCHAR || 'x' AS g FROM (VALUES (1.4), (2.5), (-2.5), (NULL)) w(v) ORDER BY v",
        "SELECT g, o, k::BIGINT + 1 AS a, MAP {'a': o}['a']::BIGINT AS b FROM t WHERE k::DOUBLE > 1.5 ORDER BY g, o",
        // TRIM([BOTH | LEADING | TRAILING] [characters] FROM x) and POSITION(text IN x).
        $"SELECT s, TRIM(s) AS a, TRIM(BOTH FROM s) AS b, TRIM(LEADING 'x' FROM s) AS c, TRIM(TRAILING 'x' FROM s) AS d, TRIM('x' FROM s) AS e, TRIM(BOTH 'x ' FROM s) AS f, POSITION('b' IN s) AS g, POSITION('ö' IN s) AS h, POSITION('b' IN s) + 1 AS i FROM {SyntaxTexts} ORDER BY s",
        // FILTER (WHERE ...): the rows an aggregate reads; none: a count of 0, the others null. Over groups, a table, windows.
        "SELECT g, count(*) FILTER (WHERE k IS NOT NULL) AS a, sum(d) FILTER (WHERE o > 1) AS b, count(DISTINCT k) FILTER (WHERE o < 3) AS c, avg(x) FILTER (WHERE x < 3) AS e, max(s) FILTER (WHERE o > 5) AS f, count(k) FILTER (WHERE o > 5) AS h, min(d) FILTER (WHERE k IS NULL) AS i, count(*) AS j FROM t GROUP BY g ORDER BY g",
        "SELECT count(*) FILTER (WHERE g = 2) AS a, sum(o) FILTER (WHERE g = 9) AS b, count(*) FILTER (WHERE g = 9) AS c, median(o) FILTER (WHERE g < 3) AS d, bool_or(k > 2) FILTER (WHERE g = 3) AS e FROM t",
        "SELECT g, o, sum(o) FILTER (WHERE k IS NOT NULL) OVER (PARTITION BY g) AS a, count(*) FILTER (WHERE o > 1) OVER (ORDER BY g, o) AS b FROM t ORDER BY g, o",
        // The WINDOW clause: a window named as it is, built on with an order or a frame, one over another; in ORDER BY.
        "SELECT g, o, sum(o) OVER w AS a, rank() OVER (w ORDER BY o DESC) AS b, max(d) OVER (w ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c, count(*) OVER w2 AS e, row_number() OVER w3 AS f FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY o), w3 AS (ORDER BY g DESC, o) ORDER BY g, o",
        // QUALIFY: the rows the window functions pick, by a window written there or a SELECT item's name; over groups;
        // before DISTINCT; with a named window.
        "SELECT g, o, s FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY o DESC) = 1 ORDER BY g",
        "SELECT g, o, rank() OVER (PARTITION BY g ORDER BY o) AS r FROM t QUALIFY r <= 2 AND k IS NOT NULL ORDER BY g, o",
        "SELECT g, sum(o) AS total FROM t GROUP BY g QUALIFY rank() OVER (ORDER BY sum(o) DESC) <= 2 ORDER BY g",
        "SELECT DISTINCT g FROM t QUALIFY count(*) OVER (PARTITION BY g) > 1 ORDER BY g",
        "SELECT g, o FROM t WINDOW w AS (PARTITION BY g ORDER BY o) QUALIFY lag(o) OVER w IS NULL OR lead(k) OVER w IS NULL ORDER BY g, o",
        "SELECT g, o FROM t WHERE o < 3 QUALIFY max(o) OVER (PARTITION BY g) = o ORDER BY g LIMIT 2",
        // A column of the FROM comes before a SELECT item of its name; an aggregate only QUALIFY has makes the query one.
        "SELECT o AS g, rank() OVER (ORDER BY o) AS r FROM t QUALIFY g = 1 ORDER BY 1, 2",
        "SELECT 1 AS one FROM t QUALIFY rank() OVER (ORDER BY sum(o)) = 1",
        // nth_value: the n-th row of the frame, or of its rows with a value; NULL where it has fewer.
        "SELECT g, o, nth_value(s, 2) OVER (PARTITION BY g ORDER BY o) AS a, nth_value(d, 1) OVER (PARTITION BY g ORDER BY o) AS b, nth_value(k, 3) OVER (PARTITION BY g ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS c FROM t ORDER BY g, o",
        "SELECT g, o, nth_value(k, 2 IGNORE NULLS) OVER (ORDER BY g, o) AS a, nth_value(s, 2 IGNORE NULLS) OVER (ORDER BY g DESC, o DESC) AS b, nth_value(k, 1 IGNORE NULLS) OVER (ORDER BY g, o) AS c, nth_value(d, 2 IGNORE NULLS) OVER (PARTITION BY g ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS e FROM t ORDER BY g, o",
        "SELECT g, o, nth_value(o, 2) OVER (ORDER BY g, o ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS a, nth_value(o, 3) OVER (ORDER BY g, o ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS b, nth_value(k, 2 IGNORE NULLS) OVER (ORDER BY g, o ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS c, nth_value(o, 2) OVER (ORDER BY g, o ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS e, nth_value(d, 2 IGNORE NULLS) OVER (ORDER BY g, o ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) AS f FROM t ORDER BY g, o",
        "SELECT g, o, nth_value(g, 2) OVER (ORDER BY o) AS a, nth_value(g + o, 4) OVER (ORDER BY g) AS b FROM t ORDER BY g, o",
        "SELECT g, nth_value(sum(o), 2) OVER (ORDER BY g) AS a, coalesce(nth_value(g, 3) OVER (ORDER BY g), 0) + 1 AS b FROM t GROUP BY g ORDER BY g",
        "SELECT g, o FROM t QUALIFY nth_value(o, 2) OVER (PARTITION BY g ORDER BY o DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) = o ORDER BY g",
        // DISTINCT ON: of the rows alike in it the first as ORDER BY sorts them.
        "SELECT DISTINCT ON (g) g, o, s FROM t ORDER BY g, o DESC",
        "SELECT DISTINCT ON (k) k, g, o FROM t ORDER BY g DESC, o DESC",
        "SELECT DISTINCT ON (g) s FROM t ORDER BY g, o",
        "SELECT DISTINCT ON (a) o + 1 AS a, s FROM t ORDER BY o, g DESC",
        "SELECT DISTINCT ON (1, o % 2) g, o, k FROM t ORDER BY g, o LIMIT 4",
        "SELECT DISTINCT ON (g) g FROM t ORDER BY g",
        "SELECT count(*) AS n FROM (SELECT DISTINCT ON (g, k) * FROM t) q",
        "SELECT DISTINCT ON (g % 2) g, sum(o) AS n FROM t GROUP BY g ORDER BY sum(o) DESC, g",
        "SELECT DISTINCT ON (g) g, o, rank() OVER (ORDER BY o, g) AS r FROM t QUALIFY r > 1 ORDER BY g, r",
        // NATURAL joins: USING the columns both sides name (null keys match nothing), in every kind of join.
        "SELECT * FROM t NATURAL JOIN u ORDER BY g, o, label",
        "SELECT g, o, k, label FROM t NATURAL LEFT JOIN u ORDER BY g, o, label",
        "SELECT k, label, g, o FROM t NATURAL RIGHT OUTER JOIN u ORDER BY label, g, o",
        "SELECT k, label, g, o FROM t NATURAL FULL JOIN u ORDER BY label, g, o",
        "SELECT * FROM (SELECT g, o, k FROM t) a NATURAL INNER JOIN (SELECT g, o, s FROM t) b ORDER BY g, o",
        // WITHIN GROUP: ISO's spelling of the quantiles.
        "SELECT g, percentile_cont(0.5) WITHIN GROUP (ORDER BY o) AS a, percentile_disc(0.3) WITHIN GROUP (ORDER BY d) AS b, percentile_cont(0.25) WITHIN GROUP (ORDER BY d ASC) AS c FROM t GROUP BY g ORDER BY g",
    ];

    private const string Wide = "(VALUES (1, 'n', 10, NULL, 30, 'x'), (2, 's', NULL, NULL, 5, NULL), (3, 'a text longer than a view holds', 7, 8, NULL, 'another text of many letters')) w(id, r, jan, feb, mar, note)";

    /// <summary>UNPIVOT: the statement, and behind a table. The rows come in the order of the table's, those of one row in that of the columns.</summary>
    public static TheoryData<string> Unpivots =>
    [
        $"UNPIVOT (SELECT * FROM {Wide}) ON jan, feb, mar INTO NAME month VALUE amount",
        $"UNPIVOT (SELECT * FROM {Wide}) ON jan, feb, mar",
        $"UNPIVOT (SELECT * FROM {Wide}) ON * EXCLUDE (id, r, note) INTO NAME month VALUE amount ORDER BY amount DESC, id LIMIT 3",
        $"SELECT * FROM {Wide} UNPIVOT (amount FOR month IN (jan, feb, mar))",
        $"SELECT * FROM {Wide} UNPIVOT INCLUDE NULLS (amount FOR month IN (jan, feb AS 'February', mar))",
        $"SELECT * FROM {Wide} UNPIVOT EXCLUDE NULLS (amount FOR month IN (jan, mar))",
        $"SELECT u.month, u.amount + 1 AS a FROM {Wide} UNPIVOT (amount FOR month IN (jan, feb, mar)) AS u WHERE u.id <> 2",
        // Texts, short and long, nulls among them; every column taken apart; a column beside others of its rows' types.
        $"UNPIVOT (SELECT id, r, note FROM {Wide}) ON r, note",
        $"SELECT * FROM (SELECT r, note FROM {Wide}) UNPIVOT INCLUDE NULLS (v FOR k IN (r, note))",
        $"UNPIVOT (SELECT id, r, note, jan FROM {Wide}) ON jan::VARCHAR, note, r INTO NAME k VALUE v",
        // Types that meet: whole numbers of several widths, decimals of several scales, dates and booleans.
        "UNPIVOT (SELECT g, o::SMALLINT AS a, k::BIGINT AS b, d::DECIMAL(9, 3) AS c FROM t) ON a, b",
        "UNPIVOT (SELECT g, t.d::DECIMAL(9, 3) AS c, 1.5::DECIMAL(3, 1) AS d, o AS e FROM t) ON c, d, e",
        "UNPIVOT (SELECT g, o > 2 AS a, g = 1 AS b FROM t) ON a, b",
        $"SELECT * FROM (SELECT d, d + 1 AS e FROM {Days}) UNPIVOT INCLUDE NULLS (v FOR k IN (d, e))",
        // Over a join and in one, in a common table expression and a subquery, one behind another; grouped by its names.
        "SELECT v, name, value FROM (UNPIVOT (SELECT t.g AS v, u.k AS a, t.o AS b FROM t JOIN u ON t.k = u.k) ON a, b) ORDER BY 1, 2, 3",
        $"SELECT x.id, month, y.r FROM (UNPIVOT (SELECT id, jan, feb FROM {Wide}) ON jan, feb INTO NAME month VALUE a) x JOIN {Wide.Replace(" w(", " y(")} ON x.id = y.id ORDER BY 1, 2",
        $"WITH q AS (UNPIVOT (SELECT * FROM {Wide}) ON jan, feb, mar INTO NAME month VALUE amount) SELECT month, sum(amount) AS s, count(*) AS n FROM q GROUP BY month ORDER BY month",
        $"SELECT month, max(amount) AS m FROM {Wide} UNPIVOT (amount FOR month IN (jan, feb, mar)) WHERE id < 3 GROUP BY ALL HAVING count(*) > 0 ORDER BY 1",
        $"SELECT id FROM {Wide} WHERE id IN (SELECT id FROM (UNPIVOT (SELECT id, jan, feb FROM {Wide}) ON jan, feb) WHERE name = 'feb') ORDER BY id",
        $"SELECT * FROM (UNPIVOT (SELECT id, jan, feb FROM {Wide}) ON jan, feb INTO NAME a VALUE b) UNPIVOT INCLUDE NULLS (d FOR c IN (id, b))",
        $"SELECT * FROM (SELECT id, jan, feb FROM {Wide}) UNPIVOT (v FOR k IN (jan, feb)) UNION ALL SELECT 9, 'x', 9",
    ];

    private const string Long = "(VALUES (2000, 'A', 1, 10, 1.50, DATE '2020-01-01', true), (2000, 'B', 1, 5, 2.25, DATE '2020-01-02', false), (2010, 'A', 2, 7, 1.50, DATE '2020-01-01', NULL), "
        + "(2010, 'A', 1, 3, 4.00, DATE '2020-01-03', true), (2010, NULL, 1, 9, NULL, NULL, true), (NULL, 'B', 2, NULL, 1.00, DATE '2020-01-02', false)) p(y, city, q, pop, d, dt, b)";

    /// <summary>PIVOT: the statement, and behind a table (the values that get columns are listed).</summary>
    public static TheoryData<string> Pivots =>
    [
        $"PIVOT (SELECT * FROM {Long}) ON y IN (2000, 2010, 2020) USING sum(pop) GROUP BY city ORDER BY city",
        $"PIVOT (SELECT city, y, pop FROM {Long}) ON y IN (2000, 2010) USING sum(pop) ORDER BY city",
        $"PIVOT (SELECT city, y, q, pop FROM {Long}) ON y IN (2000, 2010) USING sum(pop) ORDER BY city, q",
        $"PIVOT (SELECT city, y FROM {Long}) ON y IN (2000, 2010) ORDER BY city",
        $"PIVOT (SELECT * FROM {Long}) ON y IN (2000, 2010) USING sum(pop) AS s, count(*) AS n GROUP BY city ORDER BY city",
        $"PIVOT (SELECT * FROM {Long}) ON y IN (2000, 2010, 2020) USING count(DISTINCT pop) AS d, median(pop) AS m, avg(pop) AS a, stddev(pop) AS v, any_value(q) AS q GROUP BY city ORDER BY city",
        "PIVOT t ON s IN ('a', 'ab', 'b', 'none') USING count(DISTINCT k) AS d, max(o) AS m, sum(d) AS t GROUP BY g ORDER BY g",
        "SELECT g, sum(o) FILTER (WHERE k = 1 AND s = 'a') AS a, sum(o) FILTER (WHERE s = 'ab' AND k = 2) AS b, count(*) FILTER (WHERE k = 1 AND s = 'b') AS c, count(DISTINCT s) FILTER (WHERE k = 2) AS e, count(DISTINCT s) FILTER (WHERE k = 1) AS f, sum(CASE WHEN k = 2 THEN d END) AS h FROM t GROUP BY g HAVING count(*) FILTER (WHERE k = 3) >= 0 ORDER BY g",
        $"PIVOT (SELECT * FROM {Long}) ON y IN (2000 AS a, 2010 AS b), q IN (1, 2) USING max(pop) GROUP BY city ORDER BY city",
        $"PIVOT (SELECT * FROM {Long}) ON y IN (2010) USING sum(pop) + 1 AS more, min(d) AS least GROUP BY city, q ORDER BY city, q LIMIT 3",
        $"PIVOT (SELECT * FROM {Long}) ON city IN ('A', NULL) USING sum(pop) GROUP BY y ORDER BY y",
        $"PIVOT (SELECT * FROM {Long}) ON dt IN (DATE '2020-01-01', DATE '2020-01-02') USING count(*) GROUP BY y ORDER BY y",
        $"PIVOT (SELECT * FROM {Long}) ON b IN (true, false) USING sum(pop) GROUP BY y ORDER BY y",
        $"PIVOT (SELECT * FROM {Long}) ON y IN (2000, 2010) USING array_agg(pop ORDER BY pop) GROUP BY q ORDER BY q",
        // One row where nothing is left to group by, of no rows too.
        $"PIVOT (SELECT y, pop FROM {Long}) ON y IN (2000, 2010) USING sum(pop)",
        $"PIVOT (SELECT y, pop FROM {Long} WHERE q > 5) ON y IN (2000, 2010) USING count(pop)",
        // Written by hand, the other rows with a constant: a group of the value alone, all null there or not, and one without it.
        "SELECT g, sum(CASE WHEN o = 1 THEN k ELSE 0 END) AS a, sum(CASE WHEN o = 2 THEN k ELSE 0 END) AS b, sum(CASE o WHEN 3 THEN 1 ELSE 0 END) AS c, max(CASE WHEN o = 1 THEN 1 ELSE 0 END) AS d, min(CASE WHEN o = 2 THEN s ELSE 'm' END) AS e, count(CASE WHEN o = 3 THEN k ELSE 0 END) AS f FROM t GROUP BY g ORDER BY g",
        "SELECT x, sum(CASE WHEN m = 1 THEN v ELSE 0 END) AS a, sum(CASE WHEN m = 2 THEN v ELSE 0 END) AS b, max(CASE WHEN m = 1 THEN v ELSE 0 END) AS c, avg(CASE WHEN m = 2 THEN CAST(v AS DECIMAL(9, 2)) ELSE 0 END) AS d FROM (VALUES (1, 1, NULL), (1, 1, NULL), (2, 1, NULL), (2, 2, 5), (3, NULL, 7), (4, 1, -3), (5, 2, NULL), (5, NULL, NULL)) y(x, m, v) GROUP BY x ORDER BY x",
        "SELECT sum(CASE WHEN o = 1 THEN k ELSE 0 END) AS a, sum(CASE WHEN o = 2 THEN k ELSE 0 END) AS b, max(CASE WHEN o = 2 THEN k ELSE 0 END) AS c FROM t WHERE k > 1000000",
        // Of a product of decimals, which is checked.
        "SELECT g, sum(CASE WHEN o = 1 THEN CAST(k AS DECIMAL(9, 2)) * (1 - CAST(o AS DECIMAL(3, 2))) ELSE 0 END) AS a, sum(CASE WHEN o = 2 THEN CAST(k AS DECIMAL(9, 2)) * (1 - CAST(o AS DECIMAL(3, 2))) ELSE 0 END) AS b FROM t GROUP BY g ORDER BY g",
        // Behind a table: names, the names of its columns, another behind it, UNPIVOT before and after it.
        $"SELECT * FROM {Long} PIVOT (sum(pop) FOR y IN (2000, 2010) GROUP BY city) ORDER BY city",
        $"SELECT * FROM {Long} PIVOT (sum(pop) AS total, max(pop) AS most FOR y IN (2000 AS a, 2010 AS b) q IN (1, 2) GROUP BY city) ORDER BY city",
        $"SELECT z.c, a2 + 1 AS n FROM {Long} PIVOT (sum(pop) FOR y IN (2000, 2010) GROUP BY city) AS z(c, a1, a2) WHERE a2 > 0 OR a1 > 0 ORDER BY 1",
        $"SELECT z.\"2000\" AS a FROM {Long} PIVOT (sum(pop) FOR y IN (2000, 2010) GROUP BY city) AS z ORDER BY 1",
        $"SELECT * FROM (SELECT * FROM {Wide}) UNPIVOT (v FOR month IN (jan, feb, mar)) PIVOT (any_value(v) FOR id IN (1 AS one, 2 AS two, 3 AS three) GROUP BY month) ORDER BY month",
        $"SELECT * FROM {Long} PIVOT (sum(pop) FOR y IN (2000, 2010) GROUP BY city) UNPIVOT (v FOR y IN (\"2000\", \"2010\")) ORDER BY city, y",
        $"WITH w AS (PIVOT (SELECT * FROM {Long}) ON y IN (2000, 2010) USING sum(pop) AS s, count(*) AS n GROUP BY city) SELECT city, \"2000_s\", \"2010_n\" FROM w ORDER BY city",
        "SELECT * FROM (t JOIN u ON t.k = u.k) PIVOT (count(*) FOR label IN ('one', 'two', 'deux') GROUP BY g) ORDER BY g",
        "SELECT a.g, a.\"1\", b.label FROM (PIVOT t ON o IN (1, 2) USING max(s) GROUP BY g) a LEFT JOIN u b ON a.g = b.k ORDER BY 1, 3",
    ];

    /// <summary>Integers without a sign: cast, compared, met with others, computed with, added up, as keys and items.</summary>
    public static TheoryData<string> Unsigned =>
    [
        $"SELECT * FROM {Unsigneds} ORDER BY id",
        $"SELECT id, a::UINT16 AS a, b::UINT32 AS b, c::UINT64 AS c, d::VARCHAR AS e, d::DOUBLE AS f, a::BOOLEAN AS h, (id - 2)::BOOLEAN AS q, (id - 2.5)::DOUBLE::BOOLEAN AS r, (id > 2)::UTINYINT AS s, c::DECIMAL(12, 1) AS j, TRY_CAST(-id AS UINTEGER) AS k, TRY_CAST(d AS BIGINT) AS l, TRY_CAST(id * 60.25 AS UTINYINT) AS m, '200'::UTINYINT AS n, TRY_CAST('-1' AS UBIGINT) AS o, TRY_CAST('18446744073709551615' AS UBIGINT) AS p FROM {Unsigneds} ORDER BY id",
        $"SELECT id FROM {Unsigneds} WHERE a >= 2 AND c > 1000000000 AND d > 18446744073709551000 AND d <> 5 AND a > -1 AND c <> -1 AND a IN (2, 4, 5, 300) AND c BETWEEN 0 AND 4000000000 ORDER BY id",
        $"SELECT id, d > id::BIGINT AS a, d = -id AS b, c < d AS c, a = b / 1000 AS e, c > id AS f FROM {Unsigneds} ORDER BY id",
        $"SELECT id, CASE WHEN id > 2 THEN d ELSE id::BIGINT END AS a, coalesce(d, 0) AS b, CASE WHEN id > 2 THEN c ELSE -1 END AS c, greatest(a, b) AS e, [a, 7] AS f, nullif(a, 2) AS h FROM {Unsigneds} ORDER BY id",
        $"SELECT id, c::BIGINT - c AS a, a - 5 AS b, a * 50 AS c, -a AS e, -c::BIGINT AS f, d + 1 AS h, d - id::BIGINT AS j, d % 10 AS k, c % 7::UINTEGER AS m, a + 0.5 AS n, abs(c) AS o, sign(d) AS p, a - b AS q, a * a * a * a * a AS r FROM (SELECT id, a::INTEGER AS a, b, c, d FROM {Unsigneds}) y ORDER BY id",
        $"SELECT sum(a) AS a, sum(c) AS b, sum(d) AS c, avg(c) AS e, min(d) AS f, max(d) AS h, count(DISTINCT c) AS j, median(b) AS k FROM {Unsigneds}",
        $"SELECT id % 2 AS g, sum(d) AS a, max(a) AS b, list_sum(array_agg(c)) AS c, list_sum(array_agg(d)) AS e, list_max(array_agg(d)) AS f, list_avg(array_agg(b)) AS h FROM {Unsigneds} GROUP BY id % 2 ORDER BY g",
        $"SELECT a, count(*) AS n FROM (SELECT a FROM {Unsigneds} UNION ALL SELECT o FROM t UNION ALL SELECT 4) y GROUP BY a ORDER BY a",
        $"SELECT x.id, t.g, t.o FROM {Unsigneds} JOIN t ON x.a = t.o AND x.b = t.o * 1000 ORDER BY 1, 2, 3",
        $"SELECT id, sum(a) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS a, row_number() OVER (ORDER BY d DESC, id) AS b, lag(c) OVER (ORDER BY c) AS c, sum(d) OVER (ORDER BY id) AS e FROM {Unsigneds} ORDER BY id",
        $"SELECT id, MAP {{a: 'x'}}[2] AS a, MAP {{c: 'x'}}[-1] AS b, list_contains([a, 9], 2) AS c, list_contains([id::SMALLINT], 2) AS e, [id, 7, 8][a] AS f, list_sort([a, 3, 200]) AS h, CAST([id, 300] AS UINTEGER[]) AS j FROM {Unsigneds} ORDER BY id",
    ];

    private const string Unsigneds =
        "(SELECT id, id::UTINYINT AS a, (id * 1000)::USMALLINT AS b, (id * 700000000::BIGINT)::UINTEGER AS c, CASE WHEN id <> 3 THEN (18446744073709551615 - id)::UBIGINT END AS d FROM arrays) x";

    /// <summary>What is made of all rows of a partition as of a group's, beside each of them: lists in an order, of some rows, of each value once; texts joined; the value of the row of a key.</summary>
    public static TheoryData<string> PartitionLists =>
    [
        "SELECT g, o, array_agg(k ORDER BY o) OVER (PARTITION BY g) AS a, list_sort(array_agg(o) OVER ()) AS b, array_agg(o ORDER BY o DESC) FILTER (WHERE o > 1) OVER (PARTITION BY g) AS c, array_agg(DISTINCT o ORDER BY o) OVER (PARTITION BY g) AS e FROM t ORDER BY g, o",
        "SELECT g, o, string_agg(s, ',' ORDER BY o) OVER (PARTITION BY g) AS a, string_agg(s, '-') OVER (PARTITION BY g ORDER BY o DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS b, count(*) OVER (PARTITION BY g) AS c FROM t ORDER BY g, o",
        "SELECT g, o, arg_min(s, o) OVER (PARTITION BY g) AS a, max_by(k, o) OVER (PARTITION BY g) AS b, arg_max(o, o) OVER () AS c, any_value(k ORDER BY o DESC) OVER (PARTITION BY g) AS e FROM t ORDER BY g, o",
        "SELECT g, o, len(list_filter(array_agg(o) OVER (PARTITION BY g), x -> x > 1)) AS a, sum(o) OVER (PARTITION BY g ORDER BY o) AS b, row_number() OVER (PARTITION BY g ORDER BY o) AS c FROM t ORDER BY g, o",
        "SELECT g, array_agg(sum(o) ORDER BY g) OVER () AS a FROM t GROUP BY g ORDER BY g",
    ];

    /// <summary>Structs (table structs): their fields read, structs made, compared, met with others and cast; as keys, as items of lists.</summary>
    public static TheoryData<string> Structs =>
    [
        // Fields, by the column's name and by the table's; of a field, of a NULL struct; whatever the case.
        "SELECT id, s.a, x.S.b, x.s.n.c, (s).a AS e, s['B'] AS f, struct_extract(s, 'a') AS g, s.n.d, s IS NULL AS h, s.n IS NULL AS i, (s.n).c + 1 AS j FROM structs x ORDER BY id",
        "SELECT id, s.* FROM structs ORDER BY id",
        "SELECT s.a, id FROM structs WHERE s.a = 1 AND s.n.c > 1 AND s.b LIKE 'o%' ORDER BY id",
        "SELECT id FROM structs WHERE s.a IS NULL ORDER BY id",
        "SELECT id, s FROM structs ORDER BY id",
        // A table is meant before a column.
        "SELECT k.x, k.id FROM (SELECT id, id * 10 AS x, k FROM structs) k ORDER BY k.id",
        "SELECT q.k.x, y FROM (SELECT id AS y, k FROM structs) q ORDER BY y",
        // In groups, aggregates, windows, sorts, joins and subqueries.
        "SELECT s.a, count(*) AS n, sum(s.n.c) AS t, max(s.b) AS m FROM structs GROUP BY s.a ORDER BY s.a",
        "SELECT k.x, k.y, count(*) AS n FROM structs GROUP BY k ORDER BY k.x, k.y",
        "SELECT k.x + 1 AS z, max(id) AS m FROM structs GROUP BY k.x HAVING k.x > 0 ORDER BY k.x DESC",
        "SELECT id, sum(id) OVER (PARTITION BY k.x ORDER BY id) AS a, lag(s.a) OVER (ORDER BY id) AS b FROM structs ORDER BY id",
        "SELECT t.g, t.o, x.id FROM t JOIN structs x ON t.g = x.k.x AND t.o = x.k.y ORDER BY 1, 2, 3",
        "SELECT a.id AS l, b.id AS r FROM structs a JOIN structs b ON a.k = b.k ORDER BY l, r",
        "SELECT id, (SELECT count(*) FROM t WHERE t.o = x.k.y) AS n FROM structs x ORDER BY id",
        "SELECT id FROM structs x WHERE EXISTS (SELECT 1 FROM t WHERE t.g = k.x AND t.o > x.k.y) ORDER BY id",
        "SELECT id FROM structs WHERE k IN (SELECT k FROM structs WHERE id = 1) ORDER BY id",
        "SELECT count(*) AS n FROM (SELECT DISTINCT k FROM structs) q",
        "SELECT id FROM structs ORDER BY k, id",
        "SELECT id FROM structs ORDER BY k DESC, id",
        "SELECT id, k.y AS m FROM structs QUALIFY row_number() OVER (PARTITION BY k.x ORDER BY k.y, id) = 1 ORDER BY id",
        // As items of lists.
        "SELECT id, items[1].price AS a, items[1]['qty'] AS b, list_sum(list_transform(items, x -> x.price * x.qty)) AS c, len(list_filter(items, i -> i.qty > 3)) AS e, list_filter(items, i -> i.qty > 3)[1].name AS f FROM structs ORDER BY id",
        "SELECT id, x.name, x.price * x.qty AS total FROM structs, UNNEST(items) u(x) ORDER BY id, x.price",
        "SELECT x.name, sum(u.x.qty) AS n FROM structs, UNNEST(items) u(x) WHERE x.price < 5 GROUP BY x.name ORDER BY 1",
        "SELECT id, x.* FROM structs LEFT JOIN UNNEST(items) u(x) ON TRUE ORDER BY id, x.price",
        "SELECT g, list_transform(array_agg({'o': o, 's': s} ORDER BY o), i -> i.s) AS a, array_agg({'o': o, 's': s} ORDER BY o DESC)[1].o AS b FROM t GROUP BY g ORDER BY g",
        "SELECT g, o, (array_agg({'o': o, 'k': k} ORDER BY o) OVER (PARTITION BY g))[1].k AS a FROM t ORDER BY g, o",
        "SELECT id, list_transform(items, x -> {'n': x.name, 'id': id})[1].id AS a, list_contains(items, {'name': 'pen', 'price': 1.25, 'qty': 1}) AS b FROM structs WHERE id <> 4 ORDER BY id",
        // Made.
        "SELECT g, o, {'g': g, o: o + 1, 'Long name': s, 'in': {'d': d, 'n': NULL}} AS a, struct_pack(k := k, d := d).d AS b, {'x': x}.x AS c FROM t ORDER BY g, o",
        "SELECT id, struct_insert(k, z := id, w := 'w') AS a, struct_insert(s, z := id).z AS b, {'a': NULL} IS NULL AS c FROM structs ORDER BY id",
        "SELECT q.r.n, q.r.total FROM (SELECT {'n': count(*), 'total': sum(d)} AS r FROM t) q",
        "SELECT {'g': g} AS r, sum(o) AS n FROM t GROUP BY {'g': g} ORDER BY n",
        "SELECT g, {'g': g, 'n': count(*)} AS r FROM t GROUP BY g ORDER BY g",
        // Of no table, and of an aggregate's one row that is not read: a row still.
        "SELECT {'a': 1}.a AS a, {'b': {'c': 'x'}}.b.c AS b",
        "SELECT q.r.a FROM (SELECT {'a': 1} AS r, count(*) AS n FROM t) q",
        // Compared, a NULL field equal to another; met, field by field.
        "SELECT id, k = {'x': 1, 'y': 1} AS a, k <> {'x': 1, 'y': 1.0} AS b, k IS NOT DISTINCT FROM NULL AS c, k IS DISTINCT FROM {'x': id, 'y': 1} AS h, s = {'a': NULL, 'B': NULL, 'n': NULL} AS e, k IN ({'x': 2, 'y': 0}, {'x': 1, 'y': 2}) AS f, {'X': 1, 'y': id} = k AS g FROM structs ORDER BY id",
        "SELECT id, CASE WHEN id > 2 THEN k ELSE {'x': id, 'y': 0.5} END AS a, coalesce(k, {'x': 0, 'y': 0}) AS b, [k, {'x': 9, 'y': NULL}][2].x AS c, nullif(k, {'x': 1, 'y': 1}) AS e FROM structs ORDER BY id",
        "SELECT k, id FROM structs UNION ALL SELECT {'x': 1.5, 'y': 2::BIGINT}, 9 ORDER BY id",
        "SELECT count(*) AS n FROM (SELECT k FROM structs UNION SELECT {'x': 1::BIGINT, 'y': 1}) q",
        "SELECT r.a, r.b FROM (VALUES ({'a': 1, 'b': 'x'}), ({'a': 2.5, 'b': NULL})) v(r) ORDER BY r.a",
        "SELECT id, CASE WHEN id = 1 THEN items ELSE [{'name': 'n', 'price': 1, 'qty': 2.5}] END[1].qty AS q FROM structs ORDER BY id",
        // Cast, the fields paired by name: in another order, one more, one less, nested, in lists.
        "SELECT id, CAST(k AS STRUCT(y BIGINT, z VARCHAR, X DECIMAL(5,1))) AS a, (k::STRUCT(y VARCHAR)).y || '!' AS b, s::STRUCT(n STRUCT(d TIMESTAMP, c DOUBLE), a TINYINT) AS c, CAST(items AS STRUCT(qty DOUBLE, name VARCHAR)[])[1].qty AS e FROM structs ORDER BY id",
        // (A cast that fails is not reached behind a test.)
        "SELECT id, (CASE WHEN id < 3 THEN CAST({'a': id * 60, 'b': k} AS STRUCT(b STRUCT(y TINYINT), a TINYINT)) END).a AS a, (CASE WHEN s.a < 4 THEN CAST(s AS STRUCT(b VARCHAR, a TINYINT)) ELSE {'b': 'none', 'a': 0} END) AS b FROM structs ORDER BY id",
        "SELECT k.x, (SELECT max(o) FROM t WHERE t.g = q.x) AS m, list_sum(list_transform(array_agg(k), i -> i.y + k.x)) AS n FROM (SELECT k, k.x FROM structs) q GROUP BY k.x, x ORDER BY 1",
        "SELECT TRY_CAST({'a': 'x', 'b': '2'} AS STRUCT(b INTEGER, a INTEGER)) AS a, CAST({'a': [], 'b': NULL} AS STRUCT(a INTEGER[], b DATE, c INTEGER)) AS b, CAST(NULL AS STRUCT(a INTEGER)) IS NULL AS c, TRY_CAST(r AS STRUCT(a INTEGER)).a AS e FROM (SELECT {'a': s} AS r FROM t WHERE g = 1) q",
    ];

    // Queries of a column of a table: <v> of <t>.
    private static readonly string[] s_ofNestedValues =
    [
        "SELECT id, (SELECT <v> FROM <t> WHERE id = 1) AS a, (SELECT <v> FROM <t> WHERE id = 99) AS b FROM <t> ORDER BY id",
        "SELECT id FROM <t> WHERE <v> = (SELECT <v> FROM <t> WHERE id = 1) ORDER BY id",
        "SELECT id, (SELECT b.<v> FROM <t> b WHERE b.id = a.id - 3) AS c FROM <t> a WHERE id < 5 ORDER BY id",
        "SELECT id % 2 AS g, any_value(<v>) AS a, arg_min(<v>, id) AS b FROM <t> WHERE id IN (1, 2, 4) GROUP BY 1 ORDER BY 1",
        "SELECT id % 2 AS g, count(<v>) AS a, count(DISTINCT <v>) AS b, count(<v>) FILTER (WHERE id > 2) AS c, count(DISTINCT <v>) FILTER (WHERE id > 2) AS d, len(array_agg(DISTINCT <v>)) AS e FROM <t> GROUP BY 1 ORDER BY 1",
        "SELECT count(<v>) AS a, count(DISTINCT <v>) AS b, len(array_agg(DISTINCT <v>)) AS c FROM <t>",
        "SELECT id, count(<v>) OVER (PARTITION BY id % 2) AS a, count(<v>) OVER (ORDER BY id) AS b, count(<v>) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c, count(DISTINCT <v>) OVER (PARTITION BY id % 2) AS d FROM <t> ORDER BY id",
        "SELECT id, lag(<v>) OVER (ORDER BY id) AS a, lead(<v>, 3) OVER (ORDER BY id) AS b FROM <t> WHERE id < 5 ORDER BY id",
        "SELECT id, first_value(<v>) OVER (PARTITION BY id % 2 ORDER BY id) AS a, last_value(<v>) OVER (ORDER BY id) AS b, first_value(<v>) OVER (PARTITION BY id % 2) IS NULL AS c FROM <t> WHERE id < 5 ORDER BY id",
        "SELECT id FROM <t> WHERE <v> NOT IN (SELECT <v> FROM <t> WHERE id = 1) ORDER BY id",
        "SELECT id FROM <t> WHERE <v> NOT IN (SELECT <v> FROM <t>) ORDER BY id",
        "SELECT id, <v> IN (SELECT <v> FROM <t> WHERE id = 1) AS a, <v> NOT IN (SELECT <v> FROM <t> WHERE id < 4) AS b FROM <t> ORDER BY id",
    ];

    private static readonly string[] s_ofNestedValuesOnTheEngine =
    [
        "SELECT id, list_distinct([<v>, <v>]) AS a FROM <t> WHERE id IN (1, 4) AND <v> IS NOT NULL ORDER BY id",
        "SELECT id, lag(<v> IGNORE NULLS) OVER (ORDER BY id) AS a, last_value(<v> IGNORE NULLS) OVER (ORDER BY id) AS b FROM <t> WHERE id < 5 ORDER BY id",
        "SELECT id, count(DISTINCT <v>) OVER (ORDER BY id) AS a FROM <t> ORDER BY id",
        "SELECT id, MAP {<v>: id}[<v>] AS a, cardinality(MAP {<v>: 1}) AS b, map_contains(MAP {<v>: 1}, (SELECT <v> FROM <t> WHERE id = 4)) AS c FROM <t> WHERE id IN (1, 4) AND <v> IS NOT NULL ORDER BY id",
    ];

    private static IEnumerable<string> Of(string[] queries, params (string Table, string Column)[] columns) =>
        from query in queries from column in columns select query.Replace("<v>", column.Column).Replace("<t>", column.Table);

    /// <summary>Values that are lists, maps and structs under the functions that take a value as it is: picked, counted, shifted, told apart, looked for in a subquery.</summary>
    public static TheoryData<string> NestedValues => [.. Of(s_ofNestedValues, ("arrays", "a"), ("arrays", "s"), ("maps", "m"), ("structs", "k"), ("structs", "s"))];

    /// <summary>
    /// The same of lists of structs (which the Polars backend's tests do not read back), and what the managed engine alone does: windows that pass nulls over, a running count of
    /// distinct values, a list's items each once, lists, maps and structs as keys of a map.
    /// </summary>
    public static TheoryData<string> NestedValuesOfTheEngine =>
    [
        .. Of(s_ofNestedValues, ("structs", "items")),
        .. Of(s_ofNestedValuesOnTheEngine, ("arrays", "a"), ("arrays", "s"), ("maps", "m"), ("structs", "k"), ("structs", "s"), ("structs", "items")),
        "SELECT list_sort([[3], [1, 2], [], [1]]) AS a",
        "SELECT map_keys(MAP {[1, 2]: 'a', [1]: 'b'}) AS a, MAP {{'x': 1}: 'a', {'x': 2}: 'b'}[{'x': 2}] AS b",
    ];

    /// <summary>
    /// The numbers of a list's items (WITH ORDINALITY, a lambda's second name), lists side by side (list_zip, whose structs DuckDB gives no names: read by place) and
    /// maps as lists of entries and back: run by the managed engine alone.
    /// </summary>
    public static TheoryData<string> ItemsWithNumbers =>
    [
        "SELECT id, x, n FROM arrays, UNNEST(a) WITH ORDINALITY u(x, n) ORDER BY id, n",
        "SELECT id, x, u.i FROM arrays LEFT JOIN UNNEST(s) WITH ORDINALITY AS u(x, i) ON TRUE ORDER BY id, u.i",
        "SELECT id, u.unnest, ordinality FROM arrays CROSS JOIN UNNEST(d) WITH ORDINALITY u WHERE ordinality < 3 ORDER BY id, ordinality",
        "SELECT x, ordinality + 1 AS n FROM UNNEST([10, 20, 30]) WITH ORDINALITY u(x) ORDER BY 1",
        "SELECT o, count(*) AS n, sum(x) AS t FROM arrays, UNNEST(a) WITH ORDINALITY u(x, o) GROUP BY o ORDER BY o",
        "SELECT id, i, j, y FROM structs, UNNEST(items) WITH ORDINALITY u(x, i), UNNEST([x.qty, i]) WITH ORDINALITY w(y, j) ORDER BY id, i, j",
        "SELECT id, x.name, i FROM structs, UNNEST(items) WITH ORDINALITY u(x, i) ORDER BY id, i",
        "SELECT id, list_transform(a, (x, i) -> x * i) AS b, list_filter(a, (x, i) -> i > 1) AS c, list_transform(a, (x, i) -> i) AS e, list_filter(s, (x, k) -> k <= id AND x IS NOT NULL) AS f FROM arrays ORDER BY id",
        "SELECT id, list_transform(items, (x, i) -> x.qty + i) AS a, list_filter(items, (x, i) -> i = 2 OR x.qty = 1)[1].name AS b FROM structs ORDER BY id",
        "SELECT id, list_transform(a, (x, i) -> i * 10 + id) AS b, list_transform(a, (x, i) -> len(list_filter(a, (y, j) -> j < i AND y >= x))) AS c FROM arrays ORDER BY id",
        "SELECT id, list_transform(list_filter(a, (x, i) -> i <> 2), x -> x + 1) AS b, list_sum(list_transform(a, (x, i) -> CASE WHEN i % 2 = 1 THEN x ELSE -x END)) AS c FROM arrays ORDER BY id",
        // The place of an item: none where there is no such item, a NULL's that of a NULL item.
        "SELECT id, list_position(a, 1) AS a, array_position(s, 'x') AS b, list_indexof(a, NULL) AS c, list_position(d, 2.25) AS e, list_position(a, i) AS f, list_position([[id], a], a) AS h FROM arrays ORDER BY id",
        "SELECT id, list_position(items, {'name': 'pen', 'price': 1.25, 'qty': 1}) AS a FROM structs ORDER BY id",
        // Several lists of UNNEST in SELECT: side by side, NULL behind the end of the shorter ones.
        "SELECT id, unnest(a) AS x, unnest(s) AS y, unnest(d) AS z FROM arrays ORDER BY id, x, y, z",
        "SELECT unnest(a) + len(unnest([a, []])) AS x, id FROM arrays ORDER BY id, x",
        "SELECT id, unnest(a) AS x, unnest(s) AS y, sum(id) OVER (ORDER BY id) AS t FROM arrays QUALIFY t < 11 ORDER BY id, x, y",
        "SELECT g, unnest(array_agg(o ORDER BY o)) AS x, unnest(array_agg(s ORDER BY o)) AS y FROM t GROUP BY g ORDER BY g, x",
        "SELECT unnest([1, 2]) AS a, unnest(['x']) AS b, unnest(CAST(NULL AS INTEGER[])) AS c ORDER BY 1",
        // Side by side: as long as the longest list, or as the shortest.
        "SELECT id, list_transform(list_zip(a, s), z -> z[1]) AS b, list_transform(list_zip(a, s), z -> z[2]) AS c, len(list_zip(a, s, d)) AS e, len(list_zip(a, s, true)) AS f, len(list_zip(a, s, d, false)) AS g FROM arrays ORDER BY id",
        "SELECT id, list_zip(a, d)[2][2] AS b, list_zip(a, a || a, [id])[1][3] AS c, list_zip(s, true)[1][1] AS e FROM arrays ORDER BY id",
        "SELECT id, z[1] AS a, z[2] AS b FROM arrays, UNNEST(list_zip(a, d)) u(z) ORDER BY id, a, b",
        "SELECT list_zip([1, 2], ['a'])[2][1] AS a, len(list_zip(CAST(NULL AS INTEGER[]), CAST(NULL AS VARCHAR[]))) AS b",
        "SELECT list_zip([[1], []], [{'k': 1}])[1][2] AS a, list_zip([[1], [2, 3]], [{'k': 1}])[2][1] AS b, list_zip([[1]], [{'k': 1}, {'k': 2}])[2][2].k AS c",
        // A map's entries, and a map of entries.
        "SELECT id, map_entries(m) AS a, map_entries(n)[1].value AS b, map_from_entries(map_entries(m)) = m AS c, len(map_entries(m)) AS e FROM maps ORDER BY id",
        "SELECT id, map_from_entries(list_filter(map_entries(m), e -> e.value > 1)) AS a, map_from_entries(list_transform(map_entries(n), e -> {'v': e.value, 'k': e.key}))['one'] AS b FROM maps WHERE id < 5 AND id <> 2 ORDER BY id",
        "SELECT id, e.key, e.value FROM maps, UNNEST(map_entries(m)) u(e) ORDER BY id, e.key",
        "SELECT g, map_from_entries(array_agg({'k': o, 'v': s} ORDER BY o)) AS a FROM t GROUP BY g ORDER BY g",
        "SELECT id, map_from_entries(list_zip(a, s, true)) AS b FROM (SELECT id, a, s FROM arrays) q WHERE id < 5 ORDER BY id",
    ];

    /// <summary>range and generate_series in FROM, over constants.</summary>
    public static TheoryData<string> Series =>
    [
        "SELECT * FROM range(5) ORDER BY 1",
        "SELECT * FROM generate_series(5) ORDER BY 1",
        "SELECT i, i * 2 AS b FROM range(1, 10, 3) g(i) ORDER BY i",
        "SELECT generate_series AS a FROM generate_series(1, 10, 3) ORDER BY 1",
        "SELECT i FROM generate_series(10, -3, -4) AS g(i) ORDER BY i DESC",
        "SELECT i FROM range(10, 2, -4) g(i) ORDER BY i",
        "SELECT i FROM range(-3 - 1, 2 * 3 + CAST(1 AS BIGINT), +2) g(i) ORDER BY i",
        // Without a number: past the stop from the start, of a NULL.
        "SELECT count(*) AS n, sum(i) AS s FROM range(5, 1) g(i)",
        "SELECT count(*) AS n, min(i) AS s FROM generate_series(1, 5, -1) g(i)",
        "SELECT count(*) AS n FROM range(5, 5)",
        "SELECT * FROM generate_series(5, 5)",
        "SELECT * FROM range(NULL)",
        "SELECT * FROM range(1, NULL, 2)",
        "SELECT * FROM range(CAST(3 AS TINYINT)) ORDER BY 1",
        "SELECT * FROM range(TRY_CAST(300 AS TINYINT))",
        "SELECT i, n FROM range(10, 0, -3) WITH ORDINALITY g(i, n) ORDER BY n",
        "SELECT range, ordinality FROM range(3) WITH ORDINALITY ORDER BY ordinality DESC",
        "SELECT ordinality FROM generate_series(7, 9) WITH ORDINALITY ORDER BY 1",
        // Beside tables: joined on, on either side, filtered, grouped, crossed, twice.
        "SELECT i, o, s FROM range(0, 6) g(i) LEFT JOIN t ON t.o = g.i ORDER BY i, o, s",
        "SELECT o, i FROM t RIGHT JOIN generate_series(1, 9, 2) g(i) ON t.o = g.i ORDER BY i, o",
        "SELECT o, i FROM t FULL JOIN generate_series(-1, 2) g(i) ON t.o = g.i ORDER BY i, o",
        "SELECT o, s FROM t JOIN range(1, 4) g(o) USING (o) ORDER BY o, s",
        "SELECT i, j FROM range(3) a(i), range(3) b(j) WHERE i < j ORDER BY i, j",
        "SELECT i % 7 AS m, count(*) AS n, sum(i) AS s FROM range(200000) g(i) WHERE i % 3 = 0 GROUP BY i % 7 ORDER BY m",
        "SELECT i, row_number() OVER (ORDER BY i DESC) AS r FROM range(4) g(i) ORDER BY i",
        "SELECT id FROM arrays WHERE id IN (SELECT j FROM range(2, 100, 2) g(j)) ORDER BY id",
        "SELECT id, (SELECT count(*) FROM range(5) g(j) WHERE j < id) AS n FROM arrays ORDER BY id",
        "WITH d AS (SELECT i FROM range(3) g(i)) SELECT a.i, b.i AS j FROM d a JOIN d b ON a.i = b.i + 1 ORDER BY 1",
        "SELECT i FROM range(100000) g(i) ORDER BY i DESC LIMIT 3",
        "SELECT i FROM range(100000) g(i) ORDER BY i LIMIT 3 OFFSET 70000",
        // Dates (DuckDB: timestamps, so both sides cast), by days, months and years, up and down, across a leap day and 1970; without one; of what a date and intervals come to.
        "SELECT CAST(d AS DATE) AS d FROM range(DATE '2024-02-27', DATE '2024-03-02', INTERVAL 1 DAY) g(d) ORDER BY d",
        "SELECT CAST(d AS DATE) AS d, n FROM generate_series(DATE '1970-01-10', DATE '1969-12-20', INTERVAL '-7' DAY) WITH ORDINALITY g(d, n) ORDER BY n",
        "SELECT CAST(d AS DATE) AS d FROM range(DATE '2023-11-15', DATE '2024-03-15', INTERVAL 1 MONTH) g(d) ORDER BY d",
        "SELECT CAST(d AS DATE) AS d FROM generate_series(DATE '2023-11-15', DATE '2024-03-15', INTERVAL 1 MONTH) g(d) ORDER BY d",
        "SELECT CAST(d AS DATE) AS d FROM generate_series(DATE '2023-11-15', DATE '2024-03-14', INTERVAL 1 MONTH) g(d) ORDER BY d",
        "SELECT CAST(d AS DATE) AS d FROM generate_series(DATE '2024-03-15', DATE '2023-01-15', INTERVAL '-5' MONTH) g(d) ORDER BY d",
        "SELECT CAST(d AS DATE) AS d FROM range(DATE '2024-03-15', DATE '2023-12-15', INTERVAL '-1' MONTH) g(d) ORDER BY d",
        "SELECT CAST(d AS DATE) AS d FROM generate_series(CAST('1968-07-04' AS DATE), DATE '1980-07-04' - INTERVAL 1 DAY, INTERVAL 4 YEAR) g(d) ORDER BY d",
        "SELECT count(*) AS n FROM range(DATE '2024-03-15', DATE '2024-01-15', INTERVAL 1 MONTH)",
        "SELECT count(*) AS n FROM generate_series(DATE '2024-03-15', DATE '2024-04-15', INTERVAL '-1' DAY)",
        "SELECT count(*) AS n FROM range(DATE '2024-03-15', DATE '2024-03-15', INTERVAL 1 YEAR)",
        "SELECT count(*) AS n FROM range(DATE '2024-03-15', CAST(NULL AS DATE), INTERVAL 1 MONTH)",
        "SELECT month(d) AS m, count(*) AS n FROM range(DATE '2023-01-01', DATE '2025-01-01', INTERVAL 1 DAY) g(d) WHERE dayofweek(d) = 1 GROUP BY month(d) ORDER BY m",
        "SELECT CAST(g.d AS DATE) AS d, days.d AS e FROM generate_series(DATE '1999-12-30', DATE '2000-03-02', INTERVAL 1 DAY) g(d) JOIN days ON days.d = g.d ORDER BY 1",
    ];

    /// <summary>range and generate_series over the values of rows and of queries, in FROM, and as lists: run by the managed engine alone.</summary>
    public static TheoryData<string> SeriesOfRows =>
    [
        "SELECT id, j FROM arrays, range(id) g(j) ORDER BY id, j",
        "SELECT id, j FROM arrays, generate_series(id, 6, 2) g(j) ORDER BY id, j",
        "SELECT id, j FROM arrays CROSS JOIN range(5, id, -id) g(j) ORDER BY id, j",
        "SELECT id, j, n FROM arrays, generate_series(id * 10, id + 3, -4) WITH ORDINALITY g(j, n) WHERE n > 1 ORDER BY id, n",
        "SELECT x.id, g.range, x.range FROM (SELECT id, id AS range FROM arrays) x, range(x.id) g ORDER BY 1, 2",
        // A row without numbers goes, or with LEFT JOIN stays; so does one with a NULL among them.
        "SELECT o, k, i FROM t, range(k) g(i) ORDER BY o, k, i",
        "SELECT o, k, i FROM t LEFT JOIN range(k) g(i) ON TRUE ORDER BY o, k, i",
        "SELECT o, k, i, n FROM t LEFT JOIN generate_series(o, k) WITH ORDINALITY g(i, n) ON TRUE ORDER BY o, k, i",
        "SELECT id, j FROM arrays LEFT JOIN range(2) g(j) ON TRUE ORDER BY id, j",
        // Filtered, joined on, grouped, one series of another's numbers, limited.
        "SELECT id, j, t.s FROM arrays JOIN range(id) g(j) ON j > 1 JOIN t ON t.o = g.j ORDER BY id, j, t.s",
        "SELECT id, count(*) AS n, sum(j) AS s FROM arrays, range(id * 1000) g(j) GROUP BY id ORDER BY id",
        "SELECT a, b FROM range(4) x(a), range(x.a) y(b) ORDER BY a, b",
        "SELECT count(*) AS n, sum(b) AS s FROM range(3000) x(a), range(a % 200) y(b)",
        "SELECT id, j FROM arrays, range(id) g(j) WHERE j % 2 = 1 AND id > 2 ORDER BY id DESC, j LIMIT 4",
        // For the row of a query around.
        "SELECT id, (SELECT sum(j) FROM range(id) g(j)) AS s FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE EXISTS (SELECT 1 FROM generate_series(1, id) g(j) WHERE j * j = id) ORDER BY id",
        "SELECT id, j FROM arrays, LATERAL (SELECT j FROM range(id) g(j) ORDER BY j DESC LIMIT 2) q ORDER BY id, j",
        "SELECT id, j FROM arrays CROSS JOIN LATERAL (SELECT max(o) AS n FROM t WHERE t.o < arrays.id) q, range(q.n) g(j) ORDER BY id, j",
        // Of what a query gives, a table of its own: joined on either side.
        "SELECT i FROM generate_series((SELECT min(o) FROM t), (SELECT max(o) FROM t)) g(i) ORDER BY i",
        "SELECT i, count(t.o) AS n FROM generate_series(0, (SELECT max(o) + 2 FROM t)) g(i) LEFT JOIN t ON t.o = g.i GROUP BY i ORDER BY i",
        "SELECT t.o, i FROM t FULL JOIN range(1, (SELECT 4)) g(i) ON t.o = g.i ORDER BY i, o",
        "SELECT o, s FROM t JOIN range((SELECT 3)) g(o) USING (o) ORDER BY o, s",
        "SELECT * FROM range((SELECT max(o) FROM t WHERE o > 99))",
        "SELECT i FROM range(CAST(abs(-3.0) AS INTEGER)) g(i) ORDER BY i",
        // Dates of rows and of queries.
        "SELECT x, CAST(d AS DATE) AS d FROM (VALUES (1, DATE '2024-02-27', DATE '2024-03-02'), (2, DATE '1969-12-30', DATE '1970-01-02'), (3, NULL, DATE '2024-01-01'), (4, DATE '2024-01-02', DATE '2024-01-01')) v(x, a, b), generate_series(a, b, INTERVAL 1 DAY) g(d) ORDER BY x, d",
        "SELECT x, CAST(d AS DATE) AS d, n FROM (VALUES (1, DATE '2023-11-27', DATE '2024-03-27'), (2, DATE '1970-02-10', DATE '1969-10-11'), (3, DATE '2024-01-01', NULL), (4, DATE '2024-01-28', DATE '2024-02-27')) v(x, a, b) LEFT JOIN range(a, b, INTERVAL 1 MONTH) WITH ORDINALITY g(d, n) ON TRUE ORDER BY x, d",
        "SELECT x, CAST(d AS DATE) AS d FROM (VALUES (1, DATE '2023-11-27', DATE '2024-03-27'), (2, DATE '1970-02-10', DATE '1969-10-11'), (3, DATE '1970-02-10', DATE '1969-10-10')) v(x, a, b), generate_series(a, b, INTERVAL '-2' MONTH) g(d) ORDER BY x, d",
        "SELECT CAST(g.d AS DATE) AS d, count(days.d) AS n FROM generate_series((SELECT min(d) FROM days WHERE d > DATE '2000-01-01'), (SELECT min(d) + INTERVAL 40 DAY FROM days WHERE d > DATE '2000-01-01'), INTERVAL 1 DAY) g(d) LEFT JOIN days ON days.d = g.d GROUP BY g.d ORDER BY 1",
        "SELECT x, CAST(range(a, b, INTERVAL 1 MONTH) AS DATE[]) AS l, CAST(generate_series(a, b, INTERVAL 10 DAY) AS DATE[]) AS m FROM (VALUES (1, DATE '2023-11-27', DATE '2024-03-27'), (2, DATE '1970-02-10', DATE '1969-10-11')) v(x, a, b) ORDER BY x",
        "SELECT CAST(generate_series((SELECT DATE '2024-01-05'), DATE '2024-04-05', INTERVAL 1 MONTH) AS DATE[]) AS l, CAST(range(NULL, DATE '2024-04-05', INTERVAL 1 MONTH) AS DATE[]) AS e",
        "SELECT list_transform([DATE '2024-01-05', DATE '2023-12-31'], x -> len(range(x, DATE '2024-03-05', INTERVAL 1 DAY))) AS l",
        // As lists.
        "SELECT range(3) AS a, generate_series(1, 3) AS b, range(5, 1) AS c, range(5, 1, -2) AS d, range(NULL) AS e, range(1, NULL) AS f",
        "SELECT id, range(id) AS a, generate_series(id, 6, 2) AS b, range(10, id, -3) AS c, len(range(id * 100)) AS e FROM arrays ORDER BY id",
        "SELECT o, k, range(k) AS a, range(o, k + 2) AS b FROM t ORDER BY o, k",
        "SELECT id, unnest(range(id)) AS i FROM arrays ORDER BY id, i",
        "SELECT id, x FROM arrays, UNNEST(range(id, id + 2)) u(x) ORDER BY id, x",
        "SELECT id, list_transform(range(id), x -> range(x, id)) AS a, list_transform(a, x -> generate_series(x, x + 1)) AS b FROM arrays ORDER BY id",
        "SELECT id, list_filter(range(id * 3), x -> x % id = 1) AS a, list_sum(range(id)) AS b, 3 IN (SELECT unnest(range(id))) AS c FROM arrays ORDER BY id",
        "SELECT g, range(count(*)) AS a, range(min(o), max(o) + 1) AS b FROM t GROUP BY g ORDER BY g",
        "SELECT id, CASE WHEN id > 2 THEN range(6, 0, 2 - id) END AS a FROM arrays ORDER BY id",
        "SELECT id FROM arrays WHERE id > 2 AND len(range(0, 9, id - 2)) > 3 ORDER BY id",
    ];

    /// <summary>Maps (table maps): subscripts, MAP {k: v}, CAST to MAP(K, V), cardinality, map_contains, and = entry by entry in the entries' order.</summary>
    public static TheoryData<string> Maps =>
    [
        "SELECT id, m['a'] AS a, m['zz'] AS z, m['c'] AS c, n[2] AS two, cardinality(m) AS k, map_contains(m, 'a') AS h FROM maps ORDER BY id",
        "SELECT id FROM maps WHERE m['a'] = 1 AND n[1] IS NOT NULL ORDER BY id",
        "SELECT id, CAST(m AS MAP(VARCHAR, BIGINT))['b'] AS b, CAST(n AS MAP(BIGINT, VARCHAR))[2] AS v FROM maps ORDER BY id",
        "SELECT cardinality(MAP {'x': 1, 'y': 2}) AS c, MAP {'x': 1}['x'] AS v, MAP {1: 'a', 2: 'b'}[2] AS i, MAP {'x': NULL}['x'] AS n",
        // Entry-order sensitive: {a: 1, b: 2} and {b: 2, a: 1} are two values.
        "SELECT id FROM maps WHERE m = MAP {'a': 1, 'b': 2} ORDER BY id",
        "SELECT id, m <> MAP {'a': 1, 'b': 2} AS d, m IS NULL AS e, n IS NOT NULL AS f FROM maps ORDER BY id",
        "SELECT id FROM maps WHERE id > 1 AND cardinality(n) = 1 AND n[3] IS NULL ORDER BY id",
        "SELECT id, MAP {'a': [id, 1], 'b': NULL}['a'] AS a, [m, MAP {'z': 7}][2]['z'] AS b, [m, MAP {'z': 7}][1]['a'] AS c FROM maps ORDER BY id",
        "SELECT id, (CASE WHEN id > 2 THEN m ELSE MAP {'a': 50} END)['a'] AS a, coalesce(m, MAP {'b': 60})['b'] AS b FROM maps ORDER BY id",
    ];

    /// <summary>Maps as keys of a grouping, a DISTINCT, a sort and a join, compared as = compares them.</summary>
    public static TheoryData<string> MapKeys =>
    [
        "SELECT cardinality(m) AS c, count(*) AS r FROM maps GROUP BY m ORDER BY c, r",
        "SELECT count(*) AS d FROM (SELECT DISTINCT m FROM maps) x",
        "SELECT id FROM maps ORDER BY m, id",
        "SELECT a.id AS l, b.id AS r FROM maps a JOIN maps b ON a.m = b.m WHERE a.id < b.id ORDER BY l, r",
    ];

    /// <summary>Functions of texts whose other arguments are the row's own (Inazuma's alone): what is looked for, how many characters are taken and from where, repeated; characters and their numbers.</summary>
    public static TheoryData<string> TextsByRow =>
    [
        "SELECT s, left(s, 2) AS a, right(s, 2) AS b, left(s, -2) AS c, right(s, -2) AS d, left(s, 0) AS e, right(s, 0) AS f, right(s, 99) AS g FROM txt ORDER BY s",
        "SELECT id, x, left(x, i) AS a, right(x, i) AS b, left(x, -i) AS c, right(x, -i) AS d, left(x, id - 3) AS e, right(x, id - 3) AS f FROM (SELECT id, i, unnest(s) AS x FROM arrays) q ORDER BY id, x",
        "SELECT s, substr(s, 1, CAST(NULL AS INTEGER)) AS a, substr(s, CAST(NULL AS INTEGER)) AS b, left(s, CAST(NULL AS INTEGER)) AS c, right(s, CAST(NULL AS INTEGER)) AS d, substr(s, 2, NULL) AS e, left(s, NULL) AS f, right(s, NULL) AS g, substr(s, NULL, 2) AS h FROM txt ORDER BY s",
        // (Slices of texts with bounds that are NULL, past any text, and a row's own; written ones: Functions.)
        "SELECT s, s[NULL:3] AS a, s[1:NULL] AS b, s[NULL] AS c, s[1:CAST(NULL AS INTEGER)] AS d, s[CAST(NULL AS BIGINT):] AS e, s[1:3000000000] AS f, s[-9223372036854775807:2] AS g, s[-9223372036854775807:-1] AS h, s[9223372036854775807:9223372036854775807] AS i FROM txt ORDER BY s",
        "SELECT s, n, s[n:] AS a, s[:n] AS b, s[n:n + 2] AS c, s[n:3] AS d, s[2:n] AS e, s[n] AS f, s[-3:n] AS g, s[n:-2] AS h, s[NULLIF(n, 1):4] AS i, s[1:NULLIF(n, 1)] AS j FROM txt, (VALUES (-99), (-3), (-1), (0), (1), (2), (4), (99), (NULL)) w(n) ORDER BY s, n",
        "SELECT s FROM txt WHERE s[2:3] = 'xa' OR s[-1] = s[1] ORDER BY s",
        "SELECT id, x, substr(x, i) AS a, substr(x, id - 3) AS b, substr(x, id - 3, i) AS c, substr(x, -3) AS d, substr(x, 0) AS e, substr(x, 0, 2) AS f, substr(x, -10, 12) AS g, substring(x FROM id FOR 2) AS h FROM (SELECT id, i, unnest(s) AS x FROM arrays) q ORDER BY id, x",
        "SELECT a.s, b.s AS z, contains(a.s, b.s) AS c, strpos(a.s, b.s) AS d, instr(a.s, substr(b.s, 2, 1)) AS e, starts_with(a.s, left(b.s, 1)) AS f, ends_with(a.s, right(b.s, 1)) AS g, replace(a.s, substr(b.s, 2, 1), '<' || b.s || '>') AS h, position(b.s IN a.s || b.s) AS i FROM txt a, txt b ORDER BY 1, 2",
        "SELECT s, strpos(s, NULL) AS a, contains(s, NULL) AS b, replace(s, 'a', NULL) AS c, replace(s, NULL, 'a') AS d, replace(s, 'a', s) AS e, replace(s, '', 'x') AS f FROM txt ORDER BY s",
        "SELECT s FROM txt WHERE contains(s, left(s, 1) || 'x') OR starts_with(s, right(s, 1)) ORDER BY 1",
        "SELECT s, repeat(s, 3) AS a, repeat(s, 0) AS b, repeat(s, -1) AS c, repeat(s, length(s)) AS d, repeat('ab', length(s)) AS e, repeat(s, NULL) AS f FROM txt ORDER BY s",
        "SELECT i, chr(i + 65) AS a, chr(abs(i) * 1000 + 100) AS b, chr(128512) AS c, chr(0) AS d FROM num ORDER BY i",
        "SELECT s, ascii(s) AS a, unicode(s) AS b, ord(s) AS c, strlen(s) AS d FROM txt ORDER BY s",
        "SELECT s, translate(s, 'abx', 'xy') AS a, translate(s, ' .', '_日') AS b, translate(s, '本ö', 'o') AS c, translate(s, 'aab', 'xyz') AS d, translate(s, '', 'x') AS e, translate(s, 'a', 'xyz') AS f FROM txt ORDER BY s",
        "SELECT id, list_transform(s, x -> left(x, id) || right(x, 1)) AS a FROM arrays ORDER BY id",
    ];

    /// <summary>Bytes: digests, hexadecimal digits and Base64, and texts as bytes and back; edit distances (of ASCII, for DuckDB counts bytes); the names of types (Inazuma's alone).</summary>
    public static TheoryData<string> BytesAndDistances =>
    [
        "SELECT s, md5(s) AS a, sha1(s) AS b, sha256(s) AS c, md5(encode(s)) AS d, md5(NULL) AS e FROM txt ORDER BY s",
        "SELECT s, hex(s) AS a, to_hex(encode(s)) AS b, to_base64(encode(s)) AS c, base64(encode(left(s, 2))) AS d, lower(hex(s)) AS e FROM txt ORDER BY s",
        "SELECT i, hex(i) AS a, hex(i::TINYINT) AS b, hex(abs(i)::UBIGINT) AS c, hex(i::BIGINT * 4000000000) AS d, hex(NULL::VARCHAR) AS e FROM num ORDER BY i",
        "SELECT s, decode(encode(s)) AS a, decode(unhex(hex(s))) AS b, decode(from_base64(to_base64(encode(s)))) AS c, octet_length(encode(s)) AS d, hex(unhex('0' || hex(s))) AS e FROM txt ORDER BY s",
        "SELECT hex(unhex('4a4B')) AS a, hex(unhex('616')) AS b, hex(from_hex('')) AS c, hex(from_base64('')) AS d, hex(from_base64('/+8=')) AS e, unhex(NULL) IS NULL AS f, hex(NULL::BLOB) AS g, octet_length(unhex('00ff00')) AS h",
        "SELECT s FROM txt WHERE encode(s) = unhex('61') OR encode(s) > unhex('7a') ORDER BY encode(s), s",
        "SELECT count(DISTINCT encode(s)) AS a, hex(min(encode(s))) AS b, hex(max(encode(s))) AS c FROM txt",
        "SELECT hex(b) AS a, count(*) AS n FROM (SELECT encode(left(s, 1)) AS b FROM txt) q GROUP BY b ORDER BY b",
        "SELECT a.x, b.x AS y, levenshtein(a.x, b.x) AS d, editdist3(b.x, a.x) AS e, levenshtein(a.x, 'sitting') AS f, levenshtein('ab', b.x) AS g, levenshtein(a.x, NULL) AS h FROM (VALUES ('kitten'), ('sitting'), (''), ('ab'), ('ba'), (NULL), (repeat('abcdefg', 10)), (repeat('gfedcba', 11))) a(x), (VALUES ('kitten'), ('a'), (''), ('abab'), (repeat('bcdefga', 10)), (repeat('xy', 40)), (NULL)) b(x) ORDER BY 1, 2",
        "SELECT typeof(1) AS a, typeof('a') AS b, typeof(NULL) AS c, typeof(1.5) AS d, typeof([1]) AS e, typeof(DATE '2024-01-01') AS f, typeof({'a': 1, 'b': 'x'}) AS g, typeof(1.5::FLOAT) AS h, typeof(MAP {'a': 1.25}) AS i, typeof(encode('a')) AS j, typeof(hash(1)) AS k, typeof([1.5::DOUBLE]::DOUBLE[1]) AS l, typeof(levenshtein('a', 'b')) AS m",
        "SELECT i, typeof(i) AS a, typeof(sum(i) OVER ()) = typeof(sum(i) OVER ()) AS b, if(i > 3, 'x', 'y') AS c FROM num ORDER BY i",
    ];

    /// <summary>Values written by the formats of format() and printf() (Inazuma's alone but for the first).</summary>
    public static TheoryData<string> Formats =>
    [
        "SELECT s, format('{} is {}', s, s) AS a, format('{1}{{{0}}}', s, 'x') AS b, printf('%s|100%%|%s', s, s) AS c, printf('%2$s %1$s %1$s', s, 'y') AS d, format('none') AS e, format('') AS f, format('{}', NULL) AS g FROM txt ORDER BY s",
        "SELECT s, format('{:>8}|{:<8}|{:^8}|{:*^9}|{:8}|{:.2}|{:_>6.3}', s, s, s, s, s, s, s) AS a, printf('%8s|%-8s|%.2s|%-6.3s|', s, s, s, s) AS b FROM txt ORDER BY s",
        "SELECT i, format('{} {:d} {:5}|{:<5}|{:^6}|{:05d}|{:+}|{: d}|{:-d}|{:=+8d}|{:*=6}', i, i, i, i, i, i, i, i, i, i, i) AS a, format('{:x} {:X} {:6x} {:08X}', i, i, i, i) AS b FROM num ORDER BY i",
        "SELECT i, printf('%d %i %5d|%-5d|%05d|%+d|% d|%x|%X|%18x|%018X|%-18x|', i, i, i, i, i, i, i, i, i, i, i, i) AS a FROM num ORDER BY i",
        "SELECT x, format('{:,} {:_}', x, x) AS a, printf('%,d %''d %+,d', x, x, x) AS b FROM (VALUES (0), (999), (-999), (1000), (-1000), (123456), (1234567), (-1234567890), (9223372036854775807), (NULL)) v(x) ORDER BY x",
        "SELECT x, format('{:f} {:.0f} {:.2f} {:.3F} {:12.2f} {:<12.2f}|{:+.1f} {: .1f} {:012.3f} {:^12.1f}', x, x, x, x, x, x, x, x, x, x) AS a, printf('%f %.0f %.2f %12.2f %-12.2f|%+.1f % .1f %012.3f %.f', x, x, x, x, x, x, x, x, x) AS b FROM (VALUES (0::DOUBLE), (0.5), (1.5), (2.5), (-0.001), (1e-7), (1234567.891), (-1234567.891), (0.125), (1e15), (9.995), (99.995), (NULL)) v(x) ORDER BY x",
        "SELECT x, format('{:e} {:.0e} {:.2e} {:E} {:14.3e}|{:g} {:.3g} {:G} {:.10g} {:+g} {:012g}', x, x, x, x, x, x, x, x, x, x, x) AS a, printf('%e %.3e %E %g %.2g %-14g|', x, x, x, x, x, x) AS b FROM (VALUES (0::DOUBLE), (0.5), (1.5), (100), (100000), (999999.5), (1000000), (123456789), (0.0001), (0.00001), (-0.00012345), (9.995), (1e100), (-1e-100), (5e-324), (1.7976931348623157e308), (NULL)) v(x) ORDER BY x",
        "SELECT x, format('{} {:,} {:,.2f}', x, x, x) AS a, printf('%,.2f %''.3f', x, x) AS b FROM (VALUES (0.5::DOUBLE), (1234.5), (-1234567.891), (123456789012.25), (999.996), (NULL)) v(x) ORDER BY x",
        "SELECT format('{:.2f} {:g}', 1.5::FLOAT, 0.1::FLOAT) AS a, format('{:.3f}|{:8.1f}|{:,.2f}', 2.5::DECIMAL(5, 2), 1234.75::DECIMAL(9, 2), 1234567.25::DECIMAL(12, 2)) AS b, format('{:e} {:g}', 2.5::DECIMAL(5, 2), 1234.75::DECIMAL(9, 2)) AS c",
        "SELECT format('{} {} {}', true, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05') AS a, format('{:>12}|{:<12}|', DATE '2024-01-02', true) AS b, printf('%12s|%-6s|', DATE '2024-01-02', false) AS c",
        "SELECT format('{:5}|{:>5}|', '日本', '日本') AS a",
    ];

    /// <summary>
    /// JSON (Inazuma's alone). The texts are written as DuckDB writes JSON, without white space: it writes what it takes out anew, where ours is a part of the text as it stands.
    /// </summary>
    public static TheoryData<string> Json =>
    [
        $"SELECT j, j -> 'a' AS a, j ->> 'a' AS b, j -> 'b' -> 'c' AS c, j -> 'b' ->> 'c' AS d, j ->> '$.b.c' AS e, j -> 'a.b' AS f, j ->> '$.\"a.b\"' AS g, j ->> 'é' AS h FROM {JsonTexts} ORDER BY j",
        $"SELECT j, j -> 0 AS a, j -> -1 AS b, j ->> 1 AS c, j -> 'l' -> 1 AS d, j -> '$.l[0]' AS e, j ->> '$.l[-1]' AS f, j ->> '$.l[#-2]' AS g, j -> '$[1]' AS h, j -> 'l' -> 2 ->> 'x' AS i, j -> '$' AS k FROM {JsonTexts} ORDER BY j",
        $"SELECT j, json_type(j) AS a, json_type(j, 'a') AS b, json_type(j, '$.l[1]') AS c, json_array_length(j)::BIGINT AS d, json_array_length(j, 'l')::BIGINT AS e, json_keys(j) AS f, json_keys(j, 'b') AS g, json_valid(j) AS h, json_exists(j, 'a') AS i, json_exists(j, '$.l[2].x') AS k FROM {JsonTexts} ORDER BY j",
        $"SELECT j ->> 'a' AS a, count(*) AS n FROM {JsonTexts} WHERE json_extract_string(j, 'a') IS NOT NULL AND j ->> 'a' <> '2' OR (j ->> 'b') IS NULL GROUP BY j ->> 'a' ORDER BY a NULLS FIRST",
        "SELECT x, json_valid(x) AS a, CASE WHEN json_valid(x) THEN x ->> 'a' END AS b, CASE WHEN json_valid(x) AND x ->> 'a' = '1' THEN 'one' END AS c FROM (VALUES ('{\"a\":1}'), ('{\"a\":'), (''), ('a'), ('null'), (NULL), ('{\"a\":2}')) v(x) ORDER BY x",
        "SELECT '{\"a\":\"5\"}' ->> 'a' || 'x' AS a, 'x' || ('{\"a\":\"5\"}' ->> 'a') AS b, ('{\"a\":\"5\"}' ->> 'a')::INTEGER + 1 AS c, '{\"a\":1}' ->> 'a' = '1' AS d, '[1,2]' -> 5 AS e, NULL::VARCHAR -> 'a' AS f, '{\"a\":1}' -> NULL AS g",
        "SELECT list_transform(['{\"a\":1}', '{\"a\":\"b\"}'], x -> json_extract_string(x, 'a')) AS a, list_transform([1, 2], x -> x + 1) AS b",
        $"SELECT j, j -> '$.l[*]' AS a, j ->> '$.l[*]' AS b, j -> '$[*].a' AS c, j ->> '$.*' AS d, j -> '$.b.*' AS e FROM {JsonTexts} ORDER BY j",
        $$$"""SELECT j, from_json(j, '{"a":"VARCHAR","b":{"c":"VARCHAR"}}') AS a, from_json(j, '{"a":"INTEGER"}').a AS b, from_json(j, '["VARCHAR"]') AS c FROM {{{JsonTexts}}} WHERE j IS NULL OR j <> '1.5' ORDER BY j""",
        """
        SELECT from_json(j, '{"id":"INTEGER","price":"DECIMAL(7,2)","day":"DATE","tags":["VARCHAR"],"at":{"x":"DOUBLE","ok":"BOOLEAN"},"rows":[{"n":"BIGINT","l":["INTEGER"]}]}') AS r
        FROM (VALUES ('{"id":1,"price":1.5,"day":"2024-02-29","tags":["a",null,"b\"c"],"at":{"x":1.25,"ok":true},"rows":[{"n":1,"l":[1,2]},{"n":null},{"l":[]}]}'), ('{"id":"x","tags":[],"rows":[]}'), ('{"id":2,"at":null,"tags":null}'), ('null'), (NULL)) v(j) ORDER BY j
        """,
        "SELECT x, x LIKE '{%}' AS a, x LIKE '[%]%b' AS b, x LIKE '%a]%{b}%' AS c, x LIKE '{_}' AS d FROM (VALUES ('{a}'), ('[a]b'), ('xa]{b}'), (NULL), ('{')) v(x) WHERE x LIKE '%}' OR x LIKE '[%]%' OR x IS NULL ORDER BY x",
        // (Read together: before a filter and behind it, under a condition and beside it, of a dictionary's strings.)
        $"SELECT j ->> 'a' AS a, j -> 'b' AS b, json_type(j, 'a') AS c, json_exists(j, 'b') AS d, json_array_length(j, 'l')::BIGINT AS e, j ->> 'a' AS f, json_extract_string(j, '$.a') AS g FROM {JsonTexts} WHERE j ->> '$.b.c' <> 'x' OR json_type(j, 'a') = 'NULL' ORDER BY j",
        "SELECT x, CASE WHEN json_valid(x) THEN x ->> 'a' END AS a, CASE WHEN json_valid(x) THEN x ->> 'b' END AS b, CASE WHEN x LIKE '{%}' THEN x -> 'a' END AS c, CASE WHEN x LIKE '{%}' THEN x -> 'b' END AS d FROM (VALUES ('{\"a\":1,\"b\":\"x\"}'), ('{\"a\":'), (''), (NULL)) v(x) ORDER BY x",
        "SELECT j ->> 'a' AS a, j ->> 'b' AS b, count(*) AS n FROM (SELECT concat('{\"a\":', (i % 3)::VARCHAR, ',\"b\":\"', (i % 2)::VARCHAR, '\"}') AS j FROM range(5000) r(i)) q GROUP BY 1, 2 ORDER BY 1, 2",
        $"SELECT json_extract_string(j, '$.b.c') AS a, json_extract(j, '$.b') AS b, json_extract_path_text(j, 'a') AS c, json_extract_path(j, 'l') AS d FROM {JsonTexts} ORDER BY j",
    ];

    private const string JsonTexts = """
        (VALUES ('{"a":1,"b":{"c":"x"},"l":[1,"two",{"x":3}]}'), ('{"a":"it''s \"q\"","b":{"c":null,"d":[]}}'), ('{"a":null,"a.b":2,"l":[]}'), ('{"é":"ü","b":{"c":[1,2]}}'), ('[1,"two",null,{"a":2}]'), ('[]'), ('{}'),
        ('"text"'), ('12'), ('-3'), ('1.5'), ('true'), ('null'), (NULL), ('{"a":"a text that is longer than twelve bytes, with a \\ and\ta tab","b":{"c":"and one that is long and has none of them"}}')) v(j)
        """;

    /// <summary>The whole units between two times (Inazuma's alone).</summary>
    public static TheoryData<string> UnitsPassed =>
    [
        "SELECT a.d AS x, b.d AS y, date_sub('day', a.d, b.d) AS a, date_sub('week', a.d, b.d) AS b, date_sub('month', a.d, b.d) AS c, datesub('quarter', a.d, b.d) AS d, date_sub('year', a.d, b.d) AS e, date_sub('hour', a.d, b.d) AS f FROM days a, days b ORDER BY 1, 2",
        "SELECT a.ts AS x, b.ts AS y, date_sub('day', a.ts, b.ts) AS a, date_sub('week', a.ts, b.ts) AS b, date_sub('month', a.ts, b.ts) AS c, datesub('quarter', a.ts, b.ts) AS d, date_sub('year', a.ts, b.ts) AS e, date_sub('hour', a.ts, b.ts) AS f, date_sub('minute', a.ts, b.ts) AS g, date_sub('second', a.ts, b.ts) AS h FROM days a, days b ORDER BY 1, 2",
        "SELECT x, y, date_sub('month', x, y) AS a, date_sub('month', y, x) AS b, date_sub('quarter', x, y) AS c, date_sub('year', x, y) AS d, date_sub('day', x, y) AS e, date_sub('month', x, y + INTERVAL '1 hour') AS f, date_sub('month', x + INTERVAL '1 hour', y) AS g FROM (SELECT DATE '2023-12-28' + i::INTEGER AS x FROM range(70) r(i)) a, (SELECT DATE '2024-02-25' + j::INTEGER AS y FROM range(10) r(j) UNION ALL SELECT DATE '2025-02-26' + j::INTEGER FROM range(5) r(j)) b ORDER BY x, y",
        "SELECT date_sub('hour', TIME '10:30:00', TIME '12:00:00') AS a, date_sub('minute', TIME '12:00:00', TIME '10:30:30') AS b, date_sub('second', TIME '12:00:00', NULL) AS c, date_sub('month', NULL, DATE '2024-01-01') AS d",
    ];

    /// <summary>Dates and times as text by a format and out of it, made of their parts, and what lies between them (Inazuma's alone).</summary>
    public static TheoryData<string> TimesAndIntervals =>
    [
        "SELECT ts, strftime(ts, '%Y-%m-%d %H:%M:%S.%f|%y %-y %m %-m %d %-d %b %B %h %a %A') AS a, strftime(ts, '%j %-j %H %-H %I %-I %p %M %-M %S %-S %g %f %n') AS b, strftime(ts, '%u %w %U %W %V %G %c %x %X %T %z%Z %% é日') AS c FROM days ORDER BY ts",
        "SELECT d, strftime(d, '%d.%m.%Y') AS a, strftime('%Y/%m', d) AS b, strftime(d, '%Y %H:%M') AS c, strftime(d, 'none') AS e FROM days ORDER BY d",
        "SELECT s, strftime(s, '%c') AS a, strftime(ms, '%H:%M:%S.%g') AS b, strftime(us, '%f') AS c FROM units ORDER BY s",
        // (DuckDB reads -Infinity by any format, as 1900-01-01.)
        "SELECT s, try_strptime(s, '%Y-%m-%d') AS a, try_strptime(s, '%Y-%m-%d %H:%M') AS b, try_strptime(s, ['%d.%m.%Y', '%Y-%m-%d', '%Y-%m-%dT%H:%M:%S.%g']) AS c FROM casts WHERE s IS NULL OR s <> '-Infinity' ORDER BY s",
        "SELECT DATE '2026-6-3' AS a, TIMESTAMP '2026-6-3 9:05' AS b, d::DATE AS c, d::TIMESTAMP AS e, TRY_CAST(d AS DATE) AS f FROM (VALUES ('2026-6-3'), ('2026-12-3 9:5:07'), ('2026-06-13')) w(d) ORDER BY c",
        "SELECT strptime('9 feb 2024', '%d %b %Y') AS a, strptime('Fri 9 February 2024 03:04 PM', '%a %d %B %Y %I:%M %p') AS b, strptime('12:04 am', '%I:%M %p') AS c, strptime(' 2024-2-9 ', '%Y-%m-%d') AS d, strptime('2024 040', '%Y %j') AS e, strptime('69', '%y') AS f, strptime('68', '%y') AS g, strptime('20240209', '%Y%m%d') AS i, strptime('100%', '%y0%%') AS j",
        "SELECT strptime('2024-02-09 03:04:05.5', '%Y-%m-%d %H:%M:%S.%f') AS a, strptime('2024-02-09 03:04:05', '%c') AS b, strptime('2024-02-09', '%x') AS c, strptime('03:04:05', '%T') AS d, strptime('pm 5', '%p %-I') AS e, strptime('2024  01', '%Y %m') AS f, strptime('12:04 pm', '%I:%M %p') AS g, strptime('x224', 'x%Y') AS h, strptime(NULL, '%Y') AS i",
        "SELECT try_strptime(x, '%Y-%m-%d') AS a, try_strptime(x, '%I:%M') AS b, try_strptime(x, '%H %p') AS c, try_strptime(x, '%b %d') AS d, try_strptime(x, '%S.%g') AS e, x FROM (VALUES ('2024-001-02'), ('12024-01-02'), ('2024- 01-02'), ('2024-01-02x'), ('2024-02-30'), ('0:04'), ('13:04'), ('12:04'), ('15 pm'), ('Sept 1'), ('SEP 1'), ('1.1234'), ('60.1'), ('')) v(x) ORDER BY x",
        "SELECT make_date(year(d), 1, 1) AS a, make_date(year(d), month(d), 1) AS b, make_date(NULL, 1, 1) AS c FROM days WHERE d IS NULL OR year(d) > 0 ORDER BY 1, 2",
        "SELECT i, CASE WHEN i BETWEEN 3 AND 12 THEN make_date(2023, i, 30) END AS a, make_timestamp(2024, 2, 29, abs(i) % 24, 2, i % 3 + 3.5) AS b FROM num ORDER BY i",
        "SELECT make_timestamp(2024, 2, 29, 1, 2, 3.5) AS a, make_timestamp(2024, 2, 29, 23, 59, 59.999999) AS b, make_timestamp(1, 1, 1, 0, 0, 0) AS c",
        "SELECT d, d - DATE '2024-01-01' AS a, DATE '2024-01-01' - d AS b, isodow(d) AS c, d + INTERVAL '7 days' AS e, d + INTERVAL 1 WEEK AS f, d + INTERVAL '2 hours' AS g FROM days ORDER BY d",
        "SELECT ts, ts - TIMESTAMP '2024-01-01 00:00:00' AS a, ts - d AS b, d - ts AS c, extract(epoch FROM ts - TIMESTAMP '2024-01-01 00:00:00') AS e, ts + (ts - d) AS f, (ts - d) - INTERVAL '1 hour' AS g FROM days ORDER BY ts",
        "SELECT ts, ts + INTERVAL '1 day 2 hours' AS a, ts - INTERVAL '90 minutes' AS b, ts + INTERVAL 3 HOUR AS c, ts + INTERVAL '1.5 hours' AS e, ts + INTERVAL '2 weeks' AS f, ts + INTERVAL '1 month' AS h, ts - INTERVAL '1 year' AS i, ts + INTERVAL '1 quarter' AS j, ts + INTERVAL '5' MILLISECOND AS k FROM days ORDER BY ts",
        "SELECT d, i, d + i AS a, d - i AS b, ts + i * INTERVAL '1 day' AS c, ts - INTERVAL '1 hour' * i AS e, d + NULL AS f FROM days, num WHERE i BETWEEN -3 AND 5 ORDER BY d, i, ts",
        "SELECT ts - d > INTERVAL '12 hours' AS a, count(*) AS n, max(ts - d) AS b, min(d - ts) AS c FROM days WHERE d > DATE '1900-01-01' OR d IS NULL GROUP BY 1 ORDER BY 1",
        "SELECT INTERVAL '1 day' AS a, -INTERVAL '2 hours' AS b, INTERVAL '3 days' * 2 AS c",
        "SELECT ts, sum(1) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '12 hours 30 minutes' PRECEDING AND CURRENT ROW) AS a FROM days ORDER BY 1",
    ];

    /// <summary>Lists with one item more, intervals of months and of days or times at once, lists a subquery makes taken apart (Inazuma's alone).</summary>
    public static TheoryData<string> SmallThings =>
    [
        "SELECT id, list_append(a, i) AS a, list_prepend(i, a) AS b, array_append(s, 'z') AS c, array_push_front(a, 7) AS d, list_append(d, 1.255) AS e, list_append(a, NULL) AS f FROM arrays ORDER BY id",
        "SELECT list_append([1, 2], 3.5) AS a, list_append(NULL, 3) AS b, list_prepend(NULL, [1, 2]) AS c, list_append([]::INTEGER[], 1) AS d, list_append([[1], []], [2]) AS e",
        "SELECT d, d + INTERVAL '1 month 2 days' AS a, d - INTERVAL '1 month 2 days' AS b, d + INTERVAL '1 year -2 days' AS c, INTERVAL '1 month 3 hours' + d AS e, -INTERVAL '2 months 1 day' + d AS f FROM days ORDER BY d",
        "SELECT ts, ts + INTERVAL '1 month 2 days 3 hours' AS a, ts - INTERVAL '1 month 2 days 3 hours' AS b, ts - INTERVAL '1 quarter 90 minutes' AS c FROM days ORDER BY ts",
        "SELECT id, c + INTERVAL '1 month 2 hours' AS a, c - INTERVAL '1 year 2 hours' AS b FROM clock ORDER BY id",
        "SELECT id, tz + INTERVAL '1 month 2 hours' AS a, tz - INTERVAL '1 month 2 days' AS b FROM instants ORDER BY id",
        "SELECT x FROM UNNEST((SELECT list(o ORDER BY o) FROM t WHERE g = 1)) v(x) ORDER BY 1",
        "SELECT x, i FROM UNNEST((SELECT a FROM arrays WHERE id = 5)) WITH ORDINALITY v(x, i) ORDER BY 2",
        "SELECT g, o, item FROM t, UNNEST((SELECT list(k ORDER BY k) FROM u WHERE k IS NOT NULL)) v(item) ORDER BY 1, 2, 3",
        "SELECT g, o, item FROM t, UNNEST((SELECT list(u.label) FROM u WHERE u.k = t.k)) v(item) ORDER BY 1, 2, 3",
        "SELECT g, o, item FROM t LEFT JOIN UNNEST((SELECT list(u.label) FROM u WHERE u.k = t.k)) v(item) ON true ORDER BY 1, 2, 3",
        "SELECT x FROM UNNEST((SELECT a FROM arrays WHERE id = 100)) v(x)",
        "SELECT o, unnest((SELECT list(k ORDER BY k) FROM u WHERE k IS NOT NULL)) AS x FROM t WHERE g = 1 ORDER BY 1, 2",
    ];

    /// <summary>What may be left out or written another way: ANY and ALL of lists, UNION BY NAME, FROM first, TABLE, RENAME, numbers with underscores, FILTER without WHERE, MATERIALIZED, // of integers.</summary>
    public static TheoryData<string> ShortForms =>
    [
        "SELECT g, o, k, k = ANY([1, 2]) AS a, k = ANY([1, NULL]) AS b, k <> ALL([1, NULL]) AS c, k > ALL([1, 2]) AS d, k <= SOME([1, NULL]) AS e, k <> ANY([1, 1]) AS f, k = ALL([2, 2]) AS h FROM t ORDER BY g, o",
        "SELECT g, o FROM t WHERE o = ANY([1, 3]) AND g <> ALL([2]) ORDER BY g, o",
        "SELECT id, i, i = ANY(a) AS b, i <> ALL(a) AS c, i > ANY(a) AS d, i >= ALL(a) AS e, i < ANY(a) AS f, i <> ANY(a) AS g, i = ALL(a) AS h FROM arrays WHERE a IS NOT NULL ORDER BY id",
        "SELECT 1 = ANY([]::INTEGER[]) AS a, 1 > ALL([]::INTEGER[]) AS b, NULL::INTEGER = ANY([]::INTEGER[]) AS c, NULL::INTEGER <> ALL([1]) AS d, 3 > ANY(list_reverse([0, 4])) AS e, 3 > ALL(list_reverse([0, 4])) AS f",
        "SELECT g, k FROM t UNION ALL BY NAME SELECT label, k FROM u ORDER BY 1, 2, 3",
        "SELECT g, k FROM t UNION BY NAME SELECT k, g FROM t WHERE o > 1 ORDER BY g, k",
        "SELECT g FROM t UNION BY NAME SELECT 2.5 AS G UNION BY NAME SELECT 'x' AS s ORDER BY 1, 2",
        "SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b UNION ALL BY NAME SELECT 3 AS c, 4 AS a UNION ALL SELECT 5, 6, 7 ORDER BY 1, 2, 3",
        "FROM t ORDER BY g, o",
        "FROM t WHERE o > 1 ORDER BY g, o LIMIT 2",
        "FROM t SELECT g, sum(o) AS n WHERE o > 1 GROUP BY g HAVING count(*) > 0 ORDER BY g",
        "FROM t JOIN u USING (k) SELECT DISTINCT label ORDER BY label",
        "SELECT * FROM (FROM t SELECT g, max(o) AS m GROUP BY g) q WHERE EXISTS (FROM u) ORDER BY g",
        "WITH q AS (FROM u) TABLE q ORDER BY 1, 2",
        "(TABLE u) UNION ALL FROM u ORDER BY 1, 2",
        "SELECT * RENAME (g AS grp, o AS k2) FROM t ORDER BY grp, k2",
        "SELECT * EXCLUDE (s, d) REPLACE (o + 1 AS o) RENAME k AS key FROM t ORDER BY g, o",
        "SELECT t.* RENAME (g AS z), u.* RENAME (k AS y) FROM t JOIN u ON t.k = u.k ORDER BY z, o, label",
        "SELECT 1_000_000 AS a, 1_0.2_5 AS b, 1e1_0 AS c",
        "SELECT 7 // 2 AS a, -7 // 2 AS b, 7 // -2 AS c, NULL // 2 AS e, 2 + 9 // 2 * 2 AS f, 20 // 3 // 2 AS g, 7//2 AS h, 5::BIGINT // 2::SMALLINT AS i",
        "SELECT g, o, k, (g * 10 + o) // k AS a, sum(o) OVER () // 2 AS b FROM t ORDER BY g, o",
        "SELECT g, count(*) FILTER (k IS NOT NULL) AS a, sum(o) FILTER (o > 1) AS b FROM t GROUP BY g ORDER BY g",
        "WITH q AS MATERIALIZED (SELECT g FROM t), r AS NOT MATERIALIZED (SELECT g FROM q) SELECT count(*) AS n FROM q JOIN r USING (g)",
    ];

    /// <summary>Frames that leave out the row, its peers or both, of every unit and every kind of end (Inazuma's alone).</summary>
    public static TheoryData<string> Exclusions =>
    [
        .. from frame in (string[])
           [
               "ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ORDER BY o, g ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING", "ORDER BY o, g ROWS UNBOUNDED PRECEDING",
               "ORDER BY o, g ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", "ORDER BY o, g ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING", "ORDER BY o, g ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
               "ORDER BY o GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING", "ORDER BY o DESC RANGE UNBOUNDED PRECEDING", "ORDER BY o RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING", "ORDER BY k RANGE BETWEEN 1 PRECEDING AND 0 FOLLOWING",
               "PARTITION BY g ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "PARTITION BY g ORDER BY o DESC RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
           ]
           from excluded in (string[])["CURRENT ROW", "GROUP", "TIES", "NO OTHERS"]
           select $"SELECT g, o, sum(o) OVER w AS a, count(*) OVER w AS b, count(k) OVER w AS c, min(s) OVER w AS e, max(d) OVER w AS f, avg(x) OVER w AS h, round(stddev(o) OVER w, 9) AS i FROM t WINDOW w AS ({frame} EXCLUDE {excluded}) ORDER BY g, o",
        "SELECT g, o, first_value(s) OVER w AS a, last_value(s) OVER w AS b, first_value(k IGNORE NULLS) OVER w AS c, last_value(k IGNORE NULLS) OVER w AS e FROM t WINDOW w AS (ORDER BY g, o ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW) ORDER BY g, o",
        "SELECT g, o, sum(o) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS a, count(*) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS b FROM t ORDER BY g, o",
        "SELECT g, o, row_number() OVER (ORDER BY g, o ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS a, sum(o) FILTER (g > 1) OVER (ORDER BY g, o ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS b FROM t ORDER BY g, o",
        // Many rows: frames wider than a thread's states, partitions over several pieces.
        "SELECT sum(a) AS a, sum(b) AS b, sum(c) AS c, sum(e) AS e FROM (SELECT i, sum(i) OVER w AS a, max(i % 977) OVER w AS b, count(*) OVER (ORDER BY i - i % 7 GROUPS BETWEEN 300 PRECEDING AND 500 FOLLOWING EXCLUDE TIES) AS c, min(i) OVER (PARTITION BY i % 3 ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS e FROM range(40000) r(i) WINDOW w AS (PARTITION BY i % 2 ORDER BY i ROWS BETWEEN 3000 PRECEDING AND 2500 FOLLOWING EXCLUDE CURRENT ROW)) q",
    ];

    /// <summary>Letters as one character and as two, in texts short and long, and none.</summary>
    private const string Accents = "(VALUES ('caf\u00E9'), ('cafe\u0301'), ('a longer text, un caf\u00E9'), ('a longer text, un cafe\u0301'), ('\u30AC'), ('\u30AB\u3099'), ('\u1112\u1161\u11AB'), ('plain'), (''), (NULL)) w(s)";

    /// <summary>
    /// What DuckDB (2.0.1) gives otherwise, or fails on, beside a text for it that says the same: where its rule is another one, and where it has a fault (1.5 gave these rows).
    /// </summary>
    public static TheoryData<string, string> WrittenOtherwiseForDuckDB => new()
    {
        // By zero a quotient is NULL here, and an error in DuckDB.
        { "SELECT 7 // 0 AS a, 7::BIGINT // (g - g) AS b FROM t", "SELECT NULL::INTEGER AS a, NULL::BIGINT AS b FROM t" },
        // DuckDB has no WITH TIES, and gives false for ANY of a list that is NULL.
        { "SELECT g, o FROM t ORDER BY g FETCH FIRST 1 ROW WITH TIES", "SELECT g, o FROM t QUALIFY rank() OVER (ORDER BY g NULLS FIRST) <= 1 ORDER BY g" },
        { "SELECT g, o AS p FROM t ORDER BY o DESC, k IS NULL FETCH NEXT 3 ROWS WITH TIES", "SELECT g, o AS p FROM t QUALIFY rank() OVER (ORDER BY o DESC NULLS LAST, k IS NULL) <= 3 ORDER BY o DESC, k IS NULL" },
        { "SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY n DESC FETCH FIRST 1 ROW WITH TIES", "SELECT g, count(*) AS n FROM t GROUP BY g QUALIFY rank() OVER (ORDER BY count(*) DESC) <= 1 ORDER BY n DESC" },
        { "SELECT DISTINCT o FROM t ORDER BY o OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES", "SELECT DISTINCT o FROM t ORDER BY o LIMIT 1 OFFSET 1" },
        { "SELECT DISTINCT ON (g, o) o % 2 AS x FROM t ORDER BY o % 2, g FETCH FIRST 1 ROW WITH TIES", "SELECT o % 2 AS x FROM (SELECT DISTINCT g, o FROM t) q QUALIFY rank() OVER (ORDER BY o % 2, g) <= 1" },
        { "SELECT g FROM t UNION ALL SELECT g FROM t ORDER BY g OFFSET 1 ROWS FETCH FIRST 1 ROWS WITH TIES", "SELECT g FROM (SELECT g FROM t UNION ALL SELECT g FROM t) q QUALIFY rank() OVER (ORDER BY g) <= 2 AND row_number() OVER (ORDER BY g) > 1" },
        { "SELECT g FROM t ORDER BY g OFFSET 1 ROW FETCH FIRST 0 ROWS WITH TIES", "SELECT g FROM t LIMIT 0" },
        { "SELECT id, 1 = ANY(a) AS b, 1 > ALL(a) AS c FROM arrays ORDER BY id", "SELECT id, CASE WHEN a IS NOT NULL THEN 1 = ANY(a) END AS b, CASE WHEN a IS NOT NULL THEN 1 > ALL(a) END AS c FROM arrays ORDER BY id" },
        { "SELECT 0xFF AS a, 0Xff_ff AS b, 0b101 AS c, 0o17 AS d, 0xFFFFFFFFFF AS e, -0x10 AS f", "SELECT 255 AS a, 65535 AS b, 5 AS c, 15 AS d, 1099511627775 AS e, -16 AS f" },
        // The columns of a PIVOT by an expression came out as one.
        { $"PIVOT (SELECT * FROM {Long}) ON y % 100 IN (0, 10) USING sum(pop) GROUP BY city ORDER BY city",
          $"SELECT city, sum(pop) FILTER (WHERE y % 100 = 0) AS a, sum(pop) FILTER (WHERE y % 100 = 10) AS b FROM {Long} GROUP BY city ORDER BY city" },
        { $"PIVOT (SELECT * FROM {Long}) ON city || '_' || q::VARCHAR IN ('A_1', 'B_1') USING sum(pop) GROUP BY y ORDER BY y",
          $"SELECT y, sum(pop) FILTER (WHERE city = 'A' AND q = 1) AS a, sum(pop) FILTER (WHERE city = 'B' AND q = 1) AS b FROM {Long} GROUP BY y ORDER BY y" },
        // DuckDB normalizes to NFC alone, by a function of its own.
        { $"SELECT s, NORMALIZE(s) AS a, normalize(s, NFC) AS b, nfc_normalize(s) AS c, s IS NORMALIZED AS d, s IS NOT nfc NORMALIZED AS e FROM {Accents} ORDER BY s",
          $"SELECT s, nfc_normalize(s) AS a, nfc_normalize(s) AS b, nfc_normalize(s) AS c, s = nfc_normalize(s) AS d, s <> nfc_normalize(s) AS e FROM {Accents} ORDER BY s" },
        { $"SELECT NORMALIZE(s) AS n, count(*) AS c FROM {Accents} WHERE s IS NOT NORMALIZED OR s IS NULL GROUP BY 1 ORDER BY 1",
          $"SELECT nfc_normalize(s) AS n, count(*) AS c FROM {Accents} WHERE s <> nfc_normalize(s) OR s IS NULL GROUP BY 1 ORDER BY 1" },
        // A window's name in other letters is not found in ORDER BY; no milliseconds of a TIMESTAMP_NS; no distance to a NULL within a lambda.
        { "SELECT g, o FROM t WINDOW W AS (ORDER BY g DESC, o DESC) ORDER BY row_number() OVER w", "SELECT g, o FROM t ORDER BY g DESC, o DESC" },
        { "SELECT ts, v, epoch_ms(ts) AS a FROM n ORDER BY ts, v", "SELECT ts, v, epoch_ms(ts::TIMESTAMP) AS a FROM n ORDER BY ts, v" },
        { "SELECT id, list_transform([f, NULL, list_reverse(f)], x -> x <-> f) AS a FROM vectors ORDER BY id", "SELECT id, [f <-> f, NULL, list_reverse(f) <-> f] AS a FROM vectors ORDER BY id" },
    };

    // (No two quotes of a symbol at one time: which of them DuckDB takes is open.)
    private const string Trades =
        "(VALUES (1, 'A', TIMESTAMP '2024-01-01 10:00:00', 5), (2, 'B', TIMESTAMP '2024-01-01 09:59:59', 7), (3, 'A', TIMESTAMP '2024-01-01 09:00:00', 1), (4, NULL, TIMESTAMP '2024-01-01 10:00:00', 2), "
        + "(5, 'A', NULL, 3), (6, 'C', TIMESTAMP '2024-01-01 12:00:00', 4), (7, 'A', TIMESTAMP '2024-01-02 00:00:00', 9)) t(id, sym, ts, qty)";

    private const string Quotes =
        "(VALUES ('A', TIMESTAMP '2024-01-01 10:00:00', 1.5), ('A', TIMESTAMP '2024-01-01 09:30:00', 1.25), ('B', TIMESTAMP '2024-01-01 10:00:00', 7.0), (NULL, TIMESTAMP '2024-01-01 08:00:00', 0.5), "
        + "('A', TIMESTAMP '2024-01-01 11:00:00', NULL), ('B', TIMESTAMP '2024-01-01 09:00:00', 6.5), ('D', TIMESTAMP '2024-01-01 09:00:00', 4.0)) q(sym, ts, price)";

    /// <summary>As-of joins: of every kind, by each inequality, with and without equalities, by ON and USING, with conditions of one side, over and beneath other joins, in a correlated subquery.</summary>
    public static TheoryData<string> AsOfJoins =>
    [
        $"SELECT t.id, t.ts, q.ts AS seen, q.price FROM {Trades} ASOF JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF LEFT OUTER JOIN {Quotes} ON q.ts < t.ts AND q.sym = t.sym ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF INNER JOIN {Quotes} ON t.sym = q.sym AND t.ts <= q.ts ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND q.ts > t.ts ORDER BY t.id",
        $"SELECT t.id, q.sym, q.price FROM {Trades} ASOF JOIN (SELECT * FROM {Quotes} WHERE ts <> TIMESTAMP '2024-01-01 09:00:00' AND price <> 7) q ON t.ts >= q.ts ORDER BY t.id",
        $"SELECT * FROM {Trades} ASOF JOIN {Quotes} USING (sym, ts) ORDER BY id",
        $"SELECT id, sym, ts, q.ts AS seen, price FROM {Trades} ASOF LEFT JOIN {Quotes} USING (sym, ts) ORDER BY id",
        // Conditions of one side: those of the right leave its rows out before the nearest is looked for, those of the left its matches.
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts AND q.price < 1.5 ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts AND t.qty > 5 ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts AND t.qty > 4 AND q.price IS NOT NULL ORDER BY t.id",
        // Conditions behind it: of the rows it gives.
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts WHERE q.price IS NULL OR t.id < 3 ORDER BY t.id",
        $"SELECT t.id, q.ts, q.price FROM {Trades} ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts WHERE t.sym = 'A' AND t.ts < TIMESTAMP '2024-01-01 11:00:00' ORDER BY t.id",
        $"SELECT t.id, q.ts FROM {Trades} ASOF JOIN {Quotes} ON t.sym = q.sym AND t.ts <= q.ts WHERE t.ts >= TIMESTAMP '2024-01-01 10:00:00' ORDER BY t.id",
        // Of the two sides' types, and by numbers, dates and what is computed.
        $"SELECT t.id, d.day, d.n FROM {Trades} ASOF LEFT JOIN (VALUES (DATE '2024-01-01', 1), (DATE '2024-01-02', 2)) d(day, n) ON t.ts >= d.day ORDER BY t.id",
        "SELECT a.x, b.y, b.n FROM (VALUES (1), (5), (9), (NULL)) a(x) ASOF LEFT JOIN (VALUES (0.5, 'a'), (4.75, 'b'), (9.0, 'c')) b(y, n) ON a.x > b.y ORDER BY 1",
        "SELECT a.x, b.y FROM (VALUES (1), (5), (9)) a(x) ASOF LEFT JOIN (VALUES (3.0::DOUBLE), (6.5), (-1.0)) b(y) ON a.x >= b.y ORDER BY 1",
        "SELECT a.x, b.y FROM (VALUES (1), (5), (9)) a(x) ASOF LEFT JOIN (VALUES (3::BIGINT), (6), (-1)) b(y) ON a.x + 1 <= b.y * 2 AND a.x % 2 = b.y % 2 ORDER BY 1",
        "SELECT a.d, b.d AS e FROM (SELECT d FROM days) a ASOF LEFT JOIN (SELECT d FROM days) b ON a.d > b.d ORDER BY 1",
        // Among other joins, in a view of its own, beneath a grouping.
        $"SELECT t.id, q.price, p.price AS later FROM {Trades} ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ASOF LEFT JOIN {Quotes.Replace(") q(", ") p(")} ON t.sym = p.sym AND t.ts < p.ts ORDER BY t.id",
        $"SELECT t.id, u.label, q.price FROM {Trades} JOIN u ON u.k = t.id ASOF LEFT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY 1, 2",
        $"SELECT x.sym, count(*) AS n, sum(x.price) AS s, count(u.label) AS m FROM (SELECT t.id, t.sym, q.price FROM {Trades} ASOF JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts) x LEFT JOIN u ON u.k = x.id GROUP BY x.sym ORDER BY 1",
        $"SELECT u.k, (SELECT max(q.price) FROM {Trades} ASOF JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts WHERE t.id = u.k) AS p FROM u ORDER BY 1, 2",
        // The other kinds: the right rows that are no one's match come too, or the left's alone.
        $"SELECT t.id, q.sym, q.ts, q.price FROM {Trades} ASOF RIGHT JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY 1, 2, 3",
        $"SELECT t.id, q.sym, q.ts, q.price FROM {Trades} ASOF FULL JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY 1, 2, 3",
        $"SELECT t.id, q.sym, q.ts, q.price FROM {Trades} ASOF FULL OUTER JOIN (SELECT * FROM {Quotes} WHERE price IS DISTINCT FROM 7) q ON t.ts < q.ts ORDER BY 1, 2, 3",
        $"SELECT id, qty FROM {Trades} ASOF SEMI JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY 1",
        $"SELECT id, qty FROM {Trades} ASOF ANTI JOIN {Quotes} ON t.sym = q.sym AND t.ts >= q.ts ORDER BY 1",
        $"SELECT * FROM {Trades} ASOF SEMI JOIN {Quotes} USING (sym, ts) WHERE qty < 9 ORDER BY 1",
    ];

    /// <summary>Outer joins by any condition (Inazuma's alone): one that reads both sides beside equalities, none of equalities, full joins too.</summary>
    public static TheoryData<string> OuterJoins =>
    [
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k AND t.o < length(u.label) ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k AND t.o < length(u.label) AND t.g > 0 AND u.label <> 'two' ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM u RIGHT JOIN t ON t.k = u.k AND t.o + u.k > 3 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k < u.k ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t RIGHT JOIN u ON t.k < u.k AND t.o > 1 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k OR t.o = u.k ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON true ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON false ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.g = 1 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON u.k = 2 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN (SELECT * FROM u WHERE k > 100) u ON t.k < u.k ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k AND t.o < length(u.label) WHERE u.label IS NULL ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k AND t.o < length(u.label) WHERE t.g = 1 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.k, u.label FROM t FULL JOIN u ON t.k = u.k AND t.g = 1 ORDER BY 1, 2, 3, 4",
        "SELECT t.g, t.o, u.k, u.label FROM t FULL JOIN u ON t.k = u.k AND u.label <> 'two' ORDER BY 1, 2, 3, 4",
        "SELECT t.g, t.o, u.k, u.label FROM t FULL JOIN u ON t.k = u.k AND t.g = 2 AND u.label <> 'two' AND t.o < 3 ORDER BY 1, 2, 3, 4",
        "SELECT t.g, t.o, u.k, u.label FROM t FULL JOIN u ON t.k = u.k AND t.o < length(u.label) - 1 ORDER BY 1, 2, 3, 4",
        "SELECT t.g, t.o, u.k, u.label FROM t FULL JOIN u ON t.k < u.k ORDER BY 1, 2, 3, 4",
        "SELECT t.g, t.o, u.k, u.label FROM t FULL JOIN u ON t.k + u.k = 100 ORDER BY 1, 2, 3, 4",
        "SELECT a.g, a.o, b.g AS h, b.o AS p, c.label FROM t a LEFT JOIN t b ON a.g = b.g AND a.o < b.o LEFT JOIN u c ON b.k = c.k AND a.o <= length(c.label) ORDER BY 1, 2, 3, 4, 5",
        "SELECT a.g, count(b.o) AS n, max(b.o) AS m FROM t a LEFT JOIN t b ON a.g = b.g AND a.o > b.o GROUP BY a.g ORDER BY 1",
        "SELECT count(*) AS n, count(b.x) AS m, sum(b.x) AS s FROM range(3000) a(x) LEFT JOIN range(4000) b(x) ON a.x % 50 = b.x % 50 AND b.x * 10 < a.x",
        "SELECT count(*) AS n, count(a.x) AS m, sum(b.x) AS s FROM range(3000) a(x) FULL JOIN range(4000) b(x) ON a.x % 50 = b.x % 50 AND b.x * 10 < a.x",
    ];

    /// <summary>Times of day (Inazuma's alone): written, cast, compared, joined, put together, their parts, and moved, round at midnight.</summary>
    public static TheoryData<string> TimesOfDay =>
    [
        "SELECT TIME '9:5' AS a, s::TIME AS b FROM (VALUES ('9:5:7'), ('0:30'), ('19:00')) w(s) ORDER BY b",
        "SELECT TIME '10:30' AS a, TIME '10:30:01.500' AS b, '10:30'::TIME AS c, TRY_CAST('x' AS TIME) AS d, TRY_CAST('25:00' AS TIME) AS e, CAST(NULL AS TIME) AS f, TIME '10:30:01.500'::VARCHAR AS g",
        "SELECT id, c, c::VARCHAR AS a, s::TIME AS b, s::TIME = c AS d, c::TIME AS e FROM clock ORDER BY id",
        "SELECT s, TRY_CAST(s AS TIME) AS a FROM casts WHERE s NOT LIKE '____-__-__%' OR s IS NULL ORDER BY s",
        "SELECT ts, ts::TIME AS a, CAST(ts AS TIME) < TIME '12:00' AS b FROM days ORDER BY ts",
        "SELECT s::TIME AS a, ms::TIME AS b, us::TIME AS c FROM units ORDER BY us",
        "SELECT id FROM clock WHERE c = TIME '10:30' ORDER BY id",
        "SELECT id FROM clock WHERE c > '10:30' ORDER BY id",
        "SELECT id FROM clock WHERE c <> '10:30:00' ORDER BY id",
        "SELECT id FROM clock WHERE c BETWEEN TIME '09:00' AND '10:30:00.1' ORDER BY id",
        "SELECT id FROM clock WHERE c IN ('10:30', TIME '00:00', NULL) ORDER BY id",
        "SELECT id FROM clock WHERE c IS DISTINCT FROM TIME '10:30' ORDER BY id",
        "SELECT a.id, b.id AS other FROM clock a JOIN clock b ON a.c = b.c ORDER BY 1, 2",
        "SELECT a.id, b.id AS other FROM clock a LEFT JOIN clock b ON a.c = b.s::TIME AND b.id < 6 ORDER BY 1, 2",
        "SELECT a.id, count(*) AS n FROM clock a JOIN clock b ON a.c < b.c GROUP BY a.id ORDER BY 1",
        "SELECT min(c) AS a, max(c) AS b, count(DISTINCT c) AS n, min(c) FILTER (WHERE id > 100) AS d FROM clock",
        "SELECT hour(c) AS h, min(c) AS a, max(c) AS b, count(*) AS n FROM clock GROUP BY 1 ORDER BY 1",
        "SELECT c, count(*) AS n FROM clock GROUP BY c ORDER BY c DESC NULLS LAST",
        "SELECT id, coalesce(c, TIME '12:00') AS a, coalesce(c, '12:00') AS b, CASE WHEN id > 3 THEN c ELSE TIME '01:02:03' END AS d, nullif(c, TIME '10:30') AS e, greatest(c, TIME '10:00') AS f, least(c, '10:00') AS g FROM clock ORDER BY id",
        "SELECT c FROM clock UNION SELECT TIME '10:30' UNION SELECT ts::TIME FROM days ORDER BY 1",
        "SELECT id, hour(c) AS a, minute(c) AS b, second(c) AS d, millisecond(c) AS e, microsecond(c) AS f, epoch(c) AS g, extract(hour FROM c) AS h, date_part('epoch', c) AS i, epoch_ms(c) AS j FROM clock ORDER BY id",
        "SELECT id, c + INTERVAL '1 hour' AS a, c - INTERVAL '11 hours' AS b, INTERVAL '90 minutes' + c AS d, c + INTERVAL '3 days' AS e, c + INTERVAL '1 month' AS f, c - INTERVAL '25 hours' AS g FROM clock ORDER BY id",
        "SELECT id, c + m * INTERVAL '1 minute' AS a, c - m * INTERVAL '1 minute' AS b FROM clock ORDER BY id",
        "SELECT id, DATE '2024-02-29' + c AS a, c + DATE '1969-12-31' AS b FROM clock ORDER BY id",
        "SELECT id, date_diff('hour', TIME '09:30', c) AS a, date_diff('minute', c, TIME '10:00') AS b, date_diff('second', TIME '00:00', c) AS d FROM clock ORDER BY id",
        "SELECT make_time(10, 30, 1.5) AS a, make_time(0, 0, 0) AS b, make_time(23, 59, 59.999999) AS c, make_time(NULL, 1, 1) AS d",
        "SELECT id, lag(c) OVER (ORDER BY id) AS a, max(c) OVER (ORDER BY id) AS b, row_number() OVER (PARTITION BY c ORDER BY id) AS d, rank() OVER (ORDER BY c) AS e FROM clock ORDER BY id",
        "SELECT hour(c) AS h, list(c ORDER BY id) AS l, arg_max(c, id) AS a FROM clock WHERE c IS NOT NULL GROUP BY 1 ORDER BY 1",
        "SELECT id FROM clock WHERE c > (SELECT min(c) FROM clock) AND c IN (SELECT s::TIME FROM clock WHERE id < 6) ORDER BY id",
    ];

    /// <summary>UUIDs (Inazuma's alone): read from files and texts, compared, joined, grouped, sorted and put together.</summary>
    public static TheoryData<string> Uuids =>
    [
        "SELECT UUID '47183823-2574-4bfd-b411-99ed177d3e43' AS a, '4718382325744BFDB41199ED177D3E43'::UUID AS b, TRY_CAST('x' AS UUID) AS c, CAST(NULL AS UUID) AS d, UUID '{47183823-2574-4bfd-b411-99ed177d3e43}'::VARCHAR AS e",
        "SELECT id, u, u::VARCHAR AS a, TRY_CAST(s AS UUID) AS b, TRY_CAST(s AS UUID) = u AS c, u IS NULL AS d FROM uuids ORDER BY id",
        "SELECT id FROM uuids WHERE u = '47183823-2574-4bfd-b411-99ed177d3e43' ORDER BY id",
        "SELECT id FROM uuids WHERE u <> UUID '47183823-2574-4bfd-b411-99ed177d3e43' ORDER BY id",
        "SELECT id FROM uuids WHERE u > '47183823-2574-4bfd-b411-99ed177d3e42' ORDER BY id",
        "SELECT id FROM uuids WHERE u BETWEEN '23381847-7425-fd4b-b411-99ed177d3e43' AND UUID '47183823-2574-4bfd-b411-99ed177d3e42' ORDER BY id",
        "SELECT id FROM uuids WHERE u IN ('00000000-0000-0000-0000-000000000001', UUID '47183823-2574-4bfd-b411-99ed177d3e43') ORDER BY id",
        "SELECT id FROM uuids WHERE u NOT IN ('00000000-0000-0000-0000-000000000001', '47183823-2574-4bfd-b411-99ed177d3e43') ORDER BY id",
        "SELECT id FROM uuids WHERE u IS DISTINCT FROM '47183823-2574-4bfd-b411-99ed177d3e43' ORDER BY id",
        "SELECT u, count(*) AS n, max(id) AS m FROM uuids GROUP BY u ORDER BY u",
        "SELECT id, u FROM uuids ORDER BY u DESC NULLS LAST, id",
        "SELECT min(u) AS a, max(u) AS b, count(DISTINCT u) AS c, arg_max(id, u) AS d, min(u) FILTER (WHERE id > 100) AS e FROM uuids",
        "SELECT id % 2 AS k, min(u) AS a, max(u) AS b, list(u ORDER BY id) FILTER (WHERE u IS NOT NULL) AS c FROM uuids GROUP BY 1 ORDER BY 1",
        "SELECT a.id, b.id AS other FROM uuids a JOIN uuids b ON a.u = b.u ORDER BY 1, 2",
        "SELECT a.id, b.id AS other FROM uuids a LEFT JOIN (SELECT * FROM uuids WHERE id > 4) b ON a.u = b.u ORDER BY 1, 2",
        "SELECT id, coalesce(u, '00000000-0000-0000-0000-000000000009') AS a, CASE WHEN id > 3 THEN u ELSE UUID '10000000-0000-0000-0000-000000000009' END AS b, nullif(u, '47183823-2574-4bfd-b411-99ed177d3e43') AS c, greatest(u, UUID '30000000-0000-0000-0000-000000000009') AS d FROM uuids ORDER BY id",
        "SELECT u FROM uuids UNION SELECT TRY_CAST(s AS UUID) FROM uuids ORDER BY 1",
        "SELECT id, lag(u) OVER (ORDER BY id) AS a, max(u) OVER (ORDER BY id) AS b, row_number() OVER (PARTITION BY u ORDER BY id) AS c, dense_rank() OVER (ORDER BY u) AS d FROM uuids ORDER BY id",
        "SELECT id FROM uuids WHERE u IN (SELECT TRY_CAST(s AS UUID) FROM uuids WHERE s <> 'none') ORDER BY id",
        "SELECT DISTINCT u, u = '00000000-0000-0000-0000-000000000001' AS a FROM uuids ORDER BY u",
        "SELECT id, [u, '47183823-2574-4bfd-b411-99ed177d3e43'::UUID][2] AS a, list_contains([u], UUID '47183823-2574-4bfd-b411-99ed177d3e43') AS b FROM uuids ORDER BY id",
    ];

    /// <summary>Instants (Inazuma's alone), in whatever time zone the query is in: read, shown and compared, beside timestamps without a zone, their parts, moved, and in the clocks of other zones.</summary>
    public static TheoryData<string> Instants =>
    [
        "SELECT TIMESTAMPTZ '2024-01-01 10:30:00+02' AS a, TIMESTAMPTZ '2024-07-01 10:30:00' AS b, TIMESTAMP WITH TIME ZONE '2024-01-01 10:30:00Z' AS c, '2024-01-01 10:30:00.25-05:30'::TIMESTAMPTZ AS d, TRY_CAST('x' AS TIMESTAMPTZ) AS e, CAST(NULL AS TIMESTAMPTZ) AS f",
        "SELECT id, tz, tz::VARCHAR AS a, tz::TIMESTAMP AS b, tz::DATE AS c, ts::TIMESTAMPTZ AS d, ts::DATE::TIMESTAMPTZ AS e, TRY_CAST(s AS TIMESTAMPTZ) AS f FROM instants ORDER BY id",
        "SELECT id, s::TIMESTAMPTZ AS a FROM instants WHERE id < 8 ORDER BY id",
        "SELECT id FROM instants WHERE tz = TIMESTAMPTZ '2024-01-01 10:30:00+02' ORDER BY id",
        "SELECT id FROM instants WHERE tz >= '2024-03-10 07:00:00Z' ORDER BY id",
        "SELECT id FROM instants WHERE tz < '2024-03-10' ORDER BY id",
        "SELECT id FROM instants WHERE tz > TIMESTAMP '2024-01-01 23:00:00' AND tz < DATE '2024-11-03' ORDER BY id",
        "SELECT id FROM instants WHERE ts >= TIMESTAMPTZ '2024-01-02 04:00:00Z' ORDER BY id",
        "SELECT id FROM instants WHERE ms >= '2024-01-02 04:30:00.5' ORDER BY id",
        "SELECT id, tz = ts AS a, tz > ts AS b, tz BETWEEN ts AND ts + INTERVAL '10 hours' AS c FROM instants ORDER BY id",
        "SELECT a.id, b.id AS other FROM instants a JOIN instants b ON a.tz = b.ts ORDER BY 1, 2",
        "SELECT id, coalesce(tz, ts, '2024-01-01 00:00:00Z') AS a, CASE WHEN id > 4 THEN tz ELSE ts END AS b, greatest(tz, TIMESTAMPTZ '2024-01-01 12:00:00Z') AS c FROM instants ORDER BY id",
        "SELECT id, coalesce(ms, '2024-01-01') AS a FROM instants ORDER BY id",
        "SELECT tz FROM instants UNION SELECT ts FROM instants ORDER BY 1",
        "SELECT min(tz) AS a, max(tz) AS b, count(DISTINCT tz) AS c, arg_max(id, tz) AS d FROM instants",
        "SELECT tz::DATE AS d, count(*) AS n, min(tz) AS a FROM instants GROUP BY 1 ORDER BY 1",
        "SELECT id, year(tz) AS a, month(tz) AS b, day(tz) AS c, hour(tz) AS d, minute(tz) AS e, second(tz) AS f, millisecond(tz) AS g, isodow(tz) AS h, week(tz) AS i, dayofyear(tz) AS j, dayname(tz) AS k, last_day(tz) AS l FROM instants ORDER BY id",
        "SELECT id, epoch(tz) AS a, epoch_ms(tz) AS b, extract(epoch FROM tz) AS c FROM instants ORDER BY id",
        "SELECT id, date_trunc('year', tz) AS a, date_trunc('month', tz) AS b, date_trunc('week', tz) AS c, date_trunc('day', tz) AS d FROM instants ORDER BY id",
        "SELECT id, date_trunc('hour', tz) AS a, date_trunc('minute', tz) AS b, date_trunc('second', tz) AS c FROM instants WHERE id <> 7 ORDER BY id", // (DuckDB begins an hour the clocks show twice the second time)
        // (Days where the clocks change: from the day before each change and the day after, and into the hour skipped and the one shown twice. DuckDB takes back the hours before the days, PostgreSQL and we
        // the days first; and it takes '1 day' and '24 hours' in one query for the same expression. Of an hour
        // shown twice it takes the first for a day after the day before, PostgreSQL and we the second: 1058 and 1059.)
        "SELECT id, tz + INTERVAL '1 day' AS a, tz - INTERVAL '1 day' AS b, INTERVAL '1 week' + tz AS c, tz + INTERVAL '1 day 2 hours' AS d, tz + INTERVAL '1 month 2 days 3 hours' AS e, tz + INTERVAL '-3 days' AS f, tz + -INTERVAL '2 days' AS g FROM instants ORDER BY id",
        "SELECT id, tz + id * INTERVAL '1 day' AS a, tz - INTERVAL '1 day' * id AS b, tz + (id - 7) * INTERVAL '1 week' AS c, tz + id * INTERVAL '1 day 6 hours' AS d, tz + NULL::INTEGER * INTERVAL '1 day' AS e FROM instants ORDER BY id",
        "SELECT h, t + INTERVAL '1 day' AS a, t - INTERVAL '1 day' AS b, t + 0 * INTERVAL '1 day' AS c, t + INTERVAL '0 days' AS d, t + INTERVAL '1 week' AS e FROM (SELECT h, TIMESTAMPTZ '2024-03-08 00:00:00Z' + h * INTERVAL '30 minutes' AS t FROM range(200) r(h) UNION ALL SELECT 1000 + h, TIMESTAMPTZ '2024-11-01 00:00:00Z' + h * INTERVAL '30 minutes' FROM range(200) r(h)) q WHERE h NOT IN (1058, 1059) ORDER BY h",
        "SELECT id FROM instants WHERE tz > TIMESTAMPTZ '2024-03-11 12:00:00' - INTERVAL '2 days' ORDER BY id",
        "SELECT id, tz + INTERVAL '90 minutes' AS a, tz - INTERVAL '3 hours' AS b, INTERVAL '1 hour' + tz AS c, tz + INTERVAL '1 month' AS d, tz - INTERVAL '1 year' AS e, tz + id * INTERVAL '1 hour' AS f FROM instants ORDER BY id",
        "SELECT id, date_diff('day', TIMESTAMPTZ '2024-01-01 12:00:00Z', tz) AS a, date_diff('month', tz, TIMESTAMPTZ '2024-12-31 23:00:00Z') AS b, date_diff('hour', TIMESTAMPTZ '2024-03-01 12:00:00Z', tz) AS c, date_diff('minute', tz, ts) AS d FROM instants WHERE id <> 7 ORDER BY id",
        "SELECT id, tz AT TIME ZONE 'America/New_York' AS a, tz AT TIME ZONE 'Asia/Kathmandu' AS b, ts AT TIME ZONE 'America/New_York' AS c, ts AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Tokyo' AS d, timezone('Europe/London', tz) AS e FROM instants ORDER BY id",
        "SELECT id, strftime(tz, '%Y-%m-%d %H:%M:%S.%g %a') AS a FROM instants ORDER BY id",
        "SELECT to_timestamp(0) AS a, to_timestamp(1284352323) AS b, to_timestamp(-1.5) AS c, to_timestamp(NULL) AS d",
        "SELECT id, count(*) OVER (ORDER BY tz RANGE BETWEEN INTERVAL '30 hours' PRECEDING AND CURRENT ROW) AS a, lag(tz) OVER (ORDER BY id) AS b FROM instants WHERE tz IS NOT NULL ORDER BY id",
        "SELECT now() >= TIMESTAMPTZ '2024-01-01 00:00:00Z' AS a, now() - now() = INTERVAL '0 hours' AS b, current_date = now()::DATE AS c, current_timestamp = now() AS d, today() = current_date AS e, localtimestamp = now()::TIMESTAMP AS f, count(*) AS n FROM instants WHERE tz < now() - INTERVAL '1 day'",
        "SELECT [tz, ts][1] AS a, list_contains([tz], TIMESTAMPTZ '2024-01-01 08:30:00Z') AS b FROM instants ORDER BY id",
    ];

    /// <summary>The bits of integers (Inazuma's alone): put together, turned round, moved, counted, over the rows of a group and of a window; what binds before what.</summary>
    public static TheoryData<string> Bits =>
    [
        "SELECT i, i & 3 AS a, i | 4 AS b, xor(i, 1) AS c, ~i AS d, i & NULL AS e, 5 | i & 6 AS f, i::BIGINT | 4294967296 AS g, i::TINYINT & i::SMALLINT AS h FROM num ORDER BY i",
        "SELECT i, i << 2 AS a, i >> 1 AS b, i << i AS c, 1 >> i AS d, i::BIGINT << 40 AS e, i::UTINYINT << 4 AS f, i::USMALLINT >> i AS g FROM num WHERE i >= 0 ORDER BY i",
        "SELECT i, i >> 1 AS a, i >> 31 AS b, i::BIGINT >> 40 AS c, i::TINYINT >> 7 AS d FROM num ORDER BY i",
        "SELECT i, CASE WHEN i >= 0 AND i < 4 THEN i << (i + 26) END AS a, CASE WHEN i >= 0 THEN 1 << i END AS b FROM num ORDER BY i",
        "SELECT i, bit_count(i) AS a, bit_count(i::BIGINT) AS b, bit_count(i::TINYINT) AS c, bit_count(abs(i)::UTINYINT) AS d FROM num ORDER BY i",
        "SELECT bit_and(i) AS a, bit_or(i) AS b, bit_xor(i) AS c, bit_and(i::BIGINT) AS d, bit_or(i::TINYINT) AS e, bit_xor(i::SMALLINT) AS f, bit_or(DISTINCT i) AS g FROM num",
        "SELECT v > 0 AS p, bit_and(i) AS a, bit_or(i) AS b, bit_xor(i) AS c, bit_and(i) FILTER (WHERE i > 2) AS d FROM num GROUP BY v > 0 ORDER BY 1",
        "SELECT bit_and(i) AS a, bit_or(i) AS b, bit_xor(i) AS c FROM num WHERE i > 100",
        "SELECT i, bit_or(i) OVER (PARTITION BY v > 0) AS a, bit_xor(i) OVER () AS b, bit_and(i) OVER (ORDER BY i) AS c FROM num ORDER BY i",
        "SELECT i FROM num WHERE i & 1 = 0 AND i | 8 > 9 AND ~i < 0 ORDER BY i",
        "SELECT 1 | 2 + 4 AS a, 1 + 2 & 1 AS b, 4 | 1 & 1 AS c, 8 >> 1 + 1 AS d, 1 | 2 = 3 AS e, ~1 + 2 AS f, ~1 & 3 AS g, -2 ** 2 AS h, 2 ** 3 ** 2 AS i, 2 * 3 ** 2 AS j, 2 ** -1 AS k",
        "SELECT ~(200::UTINYINT) AS a, ~(200::USMALLINT) AS b, ~(200::UINTEGER) AS c, ~(200::UBIGINT) AS d, 200::UTINYINT & 15 AS e, 5::UINTEGER | -3::INTEGER AS f, 3::UINTEGER << 30 AS g, 1::UBIGINT << 63 AS h, 0 << 31 AS i",
        "SELECT f, f ** 2 AS a, 2 ** f AS b FROM num WHERE abs(f) < 1000 ORDER BY f, i",
    ];

    /// <summary>
    /// Forms of the language (Inazuma's alone): INTERSECT and EXCEPT ALL, ILIKE, rows of values without NULLs, GROUP BY and ORDER BY ALL, a star without some
    /// columns or with others, the name an item gives itself read behind it, if(), round() to tens, SEMI and ANTI joins, a LEFT JOIN that tests its left side.
    /// </summary>
    public static TheoryData<string> Forms =>
    [
        "SELECT k FROM t INTERSECT ALL SELECT k FROM u ORDER BY 1",
        "SELECT k FROM u INTERSECT ALL SELECT k FROM t ORDER BY k",
        "SELECT k FROM t EXCEPT ALL SELECT k FROM u ORDER BY 1",
        "SELECT k FROM u EXCEPT ALL SELECT k FROM t ORDER BY 1",
        "SELECT g, k FROM t INTERSECT ALL SELECT k, g FROM t ORDER BY 1, 2",
        "(SELECT o, s FROM t UNION ALL SELECT o, s FROM t) EXCEPT ALL SELECT o, s FROM t WHERE g = 1 ORDER BY 1, 2",
        "SELECT g::BIGINT AS a FROM t EXCEPT ALL (SELECT 1 UNION ALL SELECT 2.0) ORDER BY 1",
        "SELECT id, a FROM arrays INTERSECT ALL SELECT id, a FROM arrays WHERE id > 1 ORDER BY 1",
        "SELECT k FROM t WHERE false EXCEPT ALL SELECT k FROM u",
        "SELECT s, s ILIKE 'A%' AS a, s ILIKE '%AN%' AS b, s NOT ILIKE 'CHERRY' AS c, s ILIKE '%B\\%C' ESCAPE '\\' AS e, s ILIKE '%Y' AS f FROM t ORDER BY s",
        "SELECT s, s ILIKE '%WÖR%' AS a, s ILIKE '日%' AS c FROM txt ORDER BY s",
        "SELECT g, o, (g, o) = (1, 3) AS a, (g, o) <> (1, 1) AS b, (g, o) < (2, 1) AS c, (g, o) <= (2, 1) AS d, (g, o) > (1, 2) AS e, (g, o) >= (1, 2) AS f, (g, o) BETWEEN (1, 2) AND (2, 1) AS h FROM t ORDER BY g, o",
        "SELECT g, o FROM t WHERE (g, o) IN ((1, 1), (2, 2), (3, 9)) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE (g, o) NOT IN ((1, 1), (2, 2), (3, 9)) ORDER BY 1, 2",
        "SELECT g, o, (g, o) IN ((1, 1), (o, g)) AS a, (g, s) IS DISTINCT FROM (1, 'apple') AS b, (g, k) IS NOT DISTINCT FROM (2, NULL) AS c FROM t ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE (g, o) IN (SELECT o, g FROM t) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE (g, o) NOT IN (SELECT o, g FROM t) ORDER BY 1, 2",
        "SELECT g, o, (g, o) IN (SELECT o, g FROM t) AS a, (g, o) NOT IN (SELECT o, g FROM t WHERE false) AS b FROM t ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE (g, o) IN (SELECT o, g FROM t) OR o = 3 ORDER BY 1, 2",
        "SELECT g, o FROM t a WHERE (g, o) IN (SELECT b.g, max(b.o) FROM t b GROUP BY b.g) ORDER BY 1, 2",
        "SELECT g, count(*) AS n, (g, count(*)) IN (SELECT o, g FROM t) AS a FROM t GROUP BY g HAVING (g, count(*)) NOT IN (SELECT 2, 2) ORDER BY g",
        "SELECT (max(g), min(o)) IN (SELECT 3, 1) AS a FROM t",
        "SELECT g, o FROM t WHERE (g, o::BIGINT) IN (VALUES (1::BIGINT, 1), (2, 2)) ORDER BY 1, 2",
        "SELECT CASE WHEN (g, o) = (1, 2) THEN 'x' ELSE 'y' END AS a FROM t ORDER BY 1",
        "SELECT g, count(*) AS n FROM t GROUP BY ALL ORDER BY ALL",
        "SELECT g + 1 AS h, k, sum(o) AS z, 7 AS seven FROM t GROUP BY ALL ORDER BY ALL DESC",
        "SELECT 1 AS a, count(*) AS n FROM t WHERE false GROUP BY ALL",
        "SELECT g, o FROM t WHERE g = 1 GROUP BY ALL ORDER BY ALL",
        "SELECT g, k FROM t ORDER BY ALL",
        "SELECT k, g FROM t ORDER BY ALL DESC NULLS LAST",
        "SELECT DISTINCT k FROM t ORDER BY ALL",
        "SELECT k FROM t UNION ALL SELECT k FROM u ORDER BY ALL DESC",
        "SELECT * EXCLUDE (s, d) FROM t ORDER BY ALL",
        "SELECT * EXCLUDE s, 1 AS z FROM t ORDER BY g, o",
        "SELECT t.* EXCLUDE (s, d, x), u.label FROM t JOIN u ON t.k = u.k ORDER BY ALL",
        "SELECT * REPLACE (g * 2 AS g, upper(s) AS s) FROM t ORDER BY o, d",
        "SELECT * EXCLUDE (d, x) REPLACE (o + 1 AS o) FROM t ORDER BY ALL",
        "SELECT * EXCLUDE (k) FROM t JOIN u USING (k) ORDER BY ALL",
        "SELECT s.* EXCLUDE (n) REPLACE (upper(s.\"B\") AS \"B\") FROM structs ORDER BY id",
        "SELECT * REPLACE (sum(o) OVER w AS o) FROM t WINDOW w AS (PARTITION BY g) ORDER BY g, s",
        "SELECT g + 1 AS p, p * 2 AS q, q - p AS r, p FROM t ORDER BY o, p",
        "SELECT o * 2 AS p, p + 1 AS q FROM t WHERE p > 2 AND q < 7 ORDER BY 1",
        "SELECT g AS k, k AS b FROM t ORDER BY 1, 2",
        "SELECT g AS p, sum(o) AS z, z * 2 AS zz FROM t GROUP BY p HAVING z > 1 ORDER BY 1",
        "SELECT o AS p, sum(p) OVER (ORDER BY g, p) AS q FROM t ORDER BY 2",
        "SELECT g AS a, o AS a, a AS b FROM t ORDER BY 1, 2",
        "SELECT unnest([o, g]) AS v, v + 1 AS w FROM t WHERE o = 3 ORDER BY 1",
        "SELECT g, if(o > 1, 'more', 'one') AS a, if(k > 1, k, 0) AS b FROM t ORDER BY g, o",
        "SELECT i, round(i, -1) AS a, round(i::BIGINT, -1) AS b, round(i::TINYINT, -1) AS c, round(i, -3) AS d, round(i::BIGINT, -20) AS e, round(i, -12) AS f FROM num ORDER BY i, a",
        "SELECT v, round(v * 100, -1) AS a, round(v * 100, -2) AS b, round(v, -1) AS c, round(v, -9) AS d, round(f * 100, -1) AS e, round(f::FLOAT * 100, -2) AS g FROM num WHERE v IS NOT NULL AND abs(f) < 1000 ORDER BY v, f",
        "SELECT round(1250, -2) AS a, round(-1250, -2) AS b, round(1234.567, -2) AS c, round(99.99, -1) AS d, round(1350::BIGINT, -2) AS e, round(200::UTINYINT, -2) AS f, round(-9223372036854774300, -3) AS g, round(18446744073709551000::UBIGINT, -3) AS h, round(123.0::DOUBLE, -400) AS i, round(NULL::INTEGER, -1) AS j",
        "SELECT g, o FROM t SEMI JOIN u ON t.k = u.k ORDER BY 1, 2",
        "SELECT g, o FROM t ANTI JOIN u ON t.k = u.k ORDER BY 1, 2",
        "SELECT * FROM t SEMI JOIN u USING (k) ORDER BY g, o",
        "SELECT k, o FROM t ANTI JOIN u USING (k) WHERE o < 3 ORDER BY 1, 2",
        "SELECT * FROM t NATURAL SEMI JOIN u ORDER BY g, o",
        "SELECT g, o FROM t SEMI JOIN u ON t.k = u.k AND u.label LIKE 't%' AND t.o > 1 ORDER BY 1, 2",
        "SELECT g, o FROM t ANTI JOIN u ON t.k = u.k AND t.o > 2 ORDER BY 1, 2",
        "SELECT g, o FROM t SEMI JOIN u ON t.g < u.k ORDER BY 1, 2",
        "SELECT g, o FROM t ANTI JOIN u ON t.g < u.k AND u.label <> 'deux' ORDER BY 1, 2",
        "SELECT a.g, b.label FROM t a SEMI JOIN u c ON a.k = c.k JOIN u b ON a.g = b.k WHERE a.o < 9 ORDER BY 1, 2",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k AND t.g > 1 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM t LEFT JOIN u ON t.k = u.k AND t.g > 1 AND u.label <> 'deux' AND t.o < 3 ORDER BY 1, 2, 3",
        "SELECT t.g, t.o, u.label FROM u RIGHT JOIN t ON t.k = u.k AND t.o > 1 ORDER BY 1, 2, 3",
        "SELECT u.label, t.o FROM u LEFT JOIN t ON t.k = u.k AND u.label IS NOT NULL AND false ORDER BY 1, 2",
    ];

    /// <summary>Regular expressions, LIKE with any one character, and texts taken apart (Inazuma's alone).</summary>
    public static TheoryData<string> Patterns =>
    [
        "SELECT regexp_matches(repeat('a', 5000) || '!', '(a+)+$') AS a, regexp_extract_all('a-b 5 6', '-?[0-9]+') AS b, regexp_replace('$x 1.5 2.5', '\\$?\\d+\\.\\d+', '#', 'g') AS c",
        "SELECT s, regexp_matches(s, 'an') AS a, regexp_matches(s, '^a') AS b, regexp_matches(s, 'y$') AS c, regexp_matches(s, '^cherry$') AS d, regexp_matches(s, '^(apple|banana)$') AS e, regexp_matches(s, 'pp|rr') AS f, regexp_matches(s, '.*na.*') AS g FROM t ORDER BY s",
        "SELECT s, regexp_matches(s, 'a.*o') AS a, regexp_matches(s, '^[ab]') AS b, regexp_matches(s, '[^a-m]{2}') AS c, regexp_matches(s, '(an)+a') AS d, regexp_matches(s, 'A', 'i') AS e, regexp_matches(s, '^.P', 'i') AS f, regexp_matches(s, 'b%c$') AS g, regexp_matches(s, 'a.b') AS h FROM t ORDER BY s",
        "SELECT s, regexp_matches(s, '^..$') AS a, regexp_matches(s, '\\w+') AS b, regexp_matches(s, '^\\s') AS c, regexp_matches(s, '\\pL{4}') AS d, regexp_matches(s, '[[:alpha:]]{3}') AS e, regexp_matches(s, '[^\\x00-\\x7F]') AS f, regexp_matches(s, '\\.') AS g, regexp_matches(s, 'の.*') AS h, regexp_matches(s, '👨') AS i FROM txt ORDER BY s",
        "SELECT s, regexp_full_match(s, 'a.*') AS a, regexp_full_match(s, 'a|apple') AS b, regexp_full_match(s, '[a-z]+') AS c, regexp_full_match(s, 'BANANA', 'i') AS d, regexp_full_match(s, 'an') AS e, s SIMILAR TO 'b.*' AS f, s NOT SIMILAR TO '(apricot|cherry)' AS g FROM t ORDER BY s",
        "SELECT s, regexp_replace(s, 'a', 'X') AS a, regexp_replace(s, 'a', 'X', 'g') AS b, regexp_replace(s, '(.)(.)', '\\2\\1') AS c, regexp_replace(s, '(.)(.)', '\\2\\1', 'g') AS d, regexp_replace(s, '[aeiou]', '', 'g') AS e, regexp_replace(s, 'AP', '<\\0>', 'gi') AS f, regexp_replace(s, 'n', '$1', 'g') AS g, regexp_replace(s, 'zzz', 'y') AS h, regexp_replace(s, '^', '- ') AS i, regexp_replace(s, 'a', '\\\\') AS j FROM t ORDER BY s",
        "SELECT s, regexp_replace(s, '\\s+', ' ', 'g') AS a, regexp_replace(s, '\\s', '', 'g') AS b, regexp_replace(s, '[^a-z]', '日本', 'g') AS c, regexp_replace(s, '.', '<\\0>', 'g') AS d FROM txt ORDER BY s",
        "SELECT s, regexp_extract(s, '[aeiou].') AS a, regexp_extract(s, '(.)a(.)', 1) AS b, regexp_extract(s, '(.)a(.)', 2) AS c, regexp_extract(s, '(p)?r', 1) AS d, regexp_extract(s, 'AN', 0, 'i') AS e, regexp_extract(s, '^(\\w)(\\w+)', ['first', 'rest']) AS f, regexp_extract(s, 'zz') AS g FROM t ORDER BY s",
        "SELECT s, regexp_extract(s, '[^\\s]+') AS a, regexp_extract(s, '.$') AS b, regexp_extract(s, '(ö|の).', 0) AS c, regexp_extract(s, '.{6,}') AS d, regexp_extract_all(s, '\\S+') AS e, regexp_extract_all(s, '(.)a', 1) AS f, regexp_extract_all(s, '.') AS g FROM txt ORDER BY s",
        "SELECT s, regexp_extract_all(s, 'a') AS a, regexp_extract_all(s, '([a-z])(n)?', 2) AS b, regexp_extract_all(s, 'x*') AS c, regexp_extract_all(s, 'q') AS d, len(regexp_extract_all(s, '[aeiou]')) AS e FROM t ORDER BY s",
        "SELECT s, regexp_split_to_array(s, 'a') AS a, regexp_split_to_array(s, '[an]+') AS b, regexp_split_to_array(s, '') AS c, string_split_regex(s, 'P', 'i') AS d, str_split_regex(s, 'zz') AS e, regexp_split_to_array(s, '(an)') AS f FROM t ORDER BY s",
        "SELECT s, string_split(s, ' ') AS a, string_split(nullif(s, ''), '') AS b, string_split(s, '.') AS c, str_split(s, 'xx') AS d, split(s, 'bytes, ') AS e, string_split(s, CASE WHEN s = '' THEN ' ' ELSE s END) AS f, string_split(s, CASE WHEN s = '' THEN ' ' ELSE left(s, 1) END) AS g FROM txt ORDER BY s",
        "SELECT s, split_part(s, 'a', 2) AS a, split_part(s, 'a', -1) AS b, split_part(s, 'an', -2) AS c, split_part(s, 'a', 0) AS d, split_part(s, '', 2) AS e, split_part(s, '', -1) AS f, split_part(s, left(s, 1), o) AS g, split_part(s, 'a', -9) AS h FROM t ORDER BY s",
        "SELECT s, s ILIKE 'B_NANA' AS a, s LIKE 'a%_t' AS b, s LIKE '_p%' AS c, s LIKE '%\\_b\\%_' ESCAPE '\\' AS d, s LIKE '%_n_%a' AS e, s LIKE '______' AS f, s NOT LIKE '%_' AS g, s LIKE '_%_%_%_%_%_%_' AS h FROM t ORDER BY s",
        "SELECT s, s LIKE '_' AS a, s LIKE '%ö_ld%' AS b, s LIKE '日_語%' AS c, s LIKE '%_' AS d, s LIKE 'e_x%' AS e, s LIKE '%_x_%x' AS f, s ILIKE '%WÖ_L%' AS g, s LIKE '%の_キ__' AS h FROM txt ORDER BY s",
        "SELECT g, count(*) FILTER (WHERE regexp_matches(s, '[pr]{2}')) AS a, string_agg(regexp_extract(s, '^.'), '' ORDER BY o) AS b FROM t GROUP BY g ORDER BY g",
        "SELECT s FROM t WHERE regexp_matches(s, '^[a-c].*[^a]$') AND o < 3 ORDER BY s",
        "SELECT unnest(regexp_extract_all(s, '[a-z]n')) AS a FROM t ORDER BY 1",
        "SELECT unnest(string_split('a,b,,c', ',')) AS a, 1 AS b",
        "SELECT regexp_matches(NULL, 'a') AS a, regexp_matches('a', NULL) AS b, regexp_replace('a', 'a', NULL) AS c, regexp_extract(NULL::VARCHAR, 'a') AS d, regexp_extract_all(NULL::VARCHAR, 'a') AS e, string_split(NULL::VARCHAR, ',') AS f",
        "SELECT regexp_matches('a' || chr(10) || 'b', 'a.b') AS a, regexp_matches('a' || chr(10) || 'b', 'a.b', 's') AS b, regexp_matches('a' || chr(10) || 'b', 'a$') AS c, regexp_matches('a' || chr(10) || 'b', '(?m)a$') AS d, regexp_matches('a' || chr(10), 'a$') AS e, regexp_matches('a' || chr(10) || 'b', '(?m:^b)') AS f, regexp_matches('ab', '(?s)a(?-s).') AS g",
        "SELECT regexp_matches('👨x', '^.x$') AS a, regexp_matches('👨x', '^[^a]x$') AS b, regexp_matches('👨', '^[👦-👩]$') AS c, regexp_matches('👨👨', '^👨{2}$') AS d, regexp_extract('a👨é', '.é') AS e, regexp_matches('é', '^\\W$') AS f, regexp_matches('é', '\\w') AS g, regexp_matches('٣', '\\d') AS h, regexp_matches('é', '^\\p{Ll}$') AS i, regexp_matches('é', '\\PL') AS j, regexp_matches('A', '\\p{^Lu}') AS k",
        "SELECT regexp_matches('a.c', '\\Qa.c\\E') AS a, regexp_matches('abc', '\\Qa.c\\E') AS b, regexp_matches('A', '\\x41') AS c, regexp_matches('A', '\\x{41}') AS d, regexp_matches('A', '\\101') AS e, regexp_matches('a{,2}', 'a{,2}') AS f, regexp_matches('a-b', '[\\w-]b') AS g, regexp_matches(']', '[]a]') AS h, regexp_matches('^', '[\\^]') AS i, regexp_matches('b', '[^[:^alpha:]]') AS j, regexp_matches('5', '[^\\D]') AS k, regexp_matches('a.c', 'a.c', 'l') AS l, regexp_matches('ABC', 'a(?i)b') AS m, regexp_matches('aBC', 'a(?i)bc') AS n, regexp_matches('aBc', '(?i:ab)C') AS o, regexp_matches('ab', '(?P<n>a)b') AS p, regexp_matches('aab', '^a{2}b$') AS q",
        "SELECT regexp_extract('aaa', 'a{1,2}?') AS a, regexp_extract('ab', 'a|ab') AS b, regexp_extract('foobar', 'foo(?:bar|baz)') AS c, regexp_extract('2024-05-06', '(\\d+)-(\\d+)-(\\d+)', 3) AS d, regexp_extract('key=value; k2=v2', '(\\w+)=(\\w+)', ['k', 'v']) AS e, regexp_replace('John Smith', '(\\w+) (\\w+)', '\\2, \\1') AS f, regexp_escape('a.b*c') AS g",
        "SELECT count(*) AS n FROM range(100000) r(x) WHERE regexp_matches(x::VARCHAR, '^(1|2).*7$') AND regexp_matches(x::VARCHAR || 'k', '3{2}')",
        "SELECT x, regexp_replace(repeat('ab' || x::VARCHAR, 40), '[0-9]+', '<\\0>', 'g') AS a, regexp_extract_all(repeat('é' || x::VARCHAR, 9), '\\d+') AS b, string_split(repeat('a much longer piece,', 5), ',') AS c FROM range(5000) r(x) ORDER BY x",
        "SELECT s, o FROM t WHERE upper(s) LIKE '%_N%' OR regexp_matches(lower(s), 'r[iy]') ORDER BY s",
        "SELECT CASE WHEN regexp_matches(s, '[a-c]n') THEN regexp_extract(s, '(n)(.)', 2) ELSE 'no' END AS a FROM t ORDER BY 1",
    ];

    /// <summary>Aggregates of pairs of numbers, and the first and the last row's value (Inazuma's alone): over groups, rows a condition holds for, windows and frames.</summary>
    public static TheoryData<string> PairsAndEnds =>
    [
        "SELECT corr(o, k) AS a, covar_pop(o, k) AS b, covar_samp(o, k) AS c, regr_slope(o, k) AS d, regr_intercept(o, k) AS e, regr_r2(o, k) AS f, regr_count(o, k) AS g, regr_avgx(o, k) AS h, regr_avgy(o, k) AS i, regr_sxx(o, k) AS j, regr_syy(o, k) AS l, regr_sxy(o, k) AS m FROM t",
        // Two scales and types; the sides turned round.
        "SELECT corr(f, i) AS a, covar_pop(v, f) AS b, covar_samp(v, i) AS c, regr_slope(v, i) AS d, regr_slope(i, v) AS e, regr_intercept(i, v) AS g, regr_r2(v, i) AS h, regr_avgx(i, v) AS j, regr_avgy(i, v) AS l, regr_sxx(i, v) AS m, regr_syy(i, v) AS n, regr_sxy(i, v) AS p FROM num WHERE abs(f) < 1000",
        "SELECT i % 3 AS p, covar_pop(v, i) AS a, covar_samp(v, i) AS b, regr_count(v, i) AS c, regr_sxx(v, i) AS d, regr_sxy(v, i) AS e, regr_avgx(v, i) AS g FROM num GROUP BY i % 3 ORDER BY 1",
        // One pair, none, no row; x or y the same in all.
        "SELECT g, corr(o, k) AS a, covar_pop(o, k) AS b, covar_samp(o, k) AS c, regr_slope(o, k) AS d, regr_intercept(o, k) AS e, regr_r2(o, k) AS f, regr_count(o, k) AS h, regr_sxx(o, k) AS i FROM t GROUP BY g ORDER BY g",
        "SELECT corr(o, k) AS a, covar_pop(o, k) AS b, covar_samp(o, k) AS c, regr_slope(o, k) AS d, regr_intercept(o, k) AS e, regr_r2(o, k) AS f, regr_count(o, k) AS g, regr_avgx(o, k) AS h, regr_syy(o, k) AS i FROM t WHERE o > 9",
        "SELECT corr(1, o) AS a, regr_slope(1, o) AS b, regr_intercept(1, o) AS c, regr_r2(1, o) AS d, regr_slope(o, 1) AS e, regr_intercept(o, 1) AS f, regr_r2(o, 1) AS g, corr(o, 1) AS h, covar_pop(NULL, o) AS i, regr_count(o, NULL) AS j FROM t",
        "SELECT g, covar_pop(o, k) FILTER (WHERE o < 3) AS a, regr_count(o, k) FILTER (WHERE s IS NOT NULL) AS b, covar_pop(o, k) + 1 AS c FROM t GROUP BY g HAVING regr_count(o, k) > 0 ORDER BY g",
        "SELECT g, k, covar_pop(sum(o), g) OVER () AS a, sum(regr_avgy(o, g)) OVER () AS b FROM t GROUP BY g, k ORDER BY g, k",
        // Over a partition, the rows so far and frames of them.
        "SELECT id, covar_pop(len, id) OVER (PARTITION BY id % 2) AS a, regr_slope(len, id) OVER (ORDER BY id) AS b, regr_count(len, id) OVER (ORDER BY id) AS c, covar_samp(len, id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS d, covar_samp(len, id) OVER (ORDER BY id DESC) AS e, regr_r2(NULL, id) OVER (ORDER BY id) AS f FROM vectors ORDER BY id",
        // The first and the last value, a NULL one too: as the rows come, in an order, of the rows of a condition.
        "SELECT g, first(s ORDER BY o) AS a, last(s ORDER BY o) AS b, first(k ORDER BY o DESC) AS c, last(k ORDER BY o DESC) AS d, first(d ORDER BY k, o) AS e, last(s ORDER BY k DESC NULLS LAST, o) AS f FROM t GROUP BY g ORDER BY g",
        "SELECT first(k ORDER BY g, o) AS a, last(k ORDER BY g, o) AS b, first(k ORDER BY g, o) FILTER (WHERE o = 2) AS c, last(s ORDER BY g, o) FILTER (WHERE g = 1) AS d, first(o ORDER BY g) FILTER (WHERE o > 9) AS e FROM t",
        "SELECT first(o ORDER BY g, o) AS a, last(o ORDER BY g, o) AS b FROM t WHERE o > 9",
        "SELECT first(x) AS a, last(x) AS b, first(x) FILTER (WHERE x > 1) AS c, last(x) FILTER (WHERE x < 3) AS d FROM (SELECT o AS x FROM t WHERE g = 1 ORDER BY o) y",
        "SELECT g, o, first(k) OVER (PARTITION BY g ORDER BY o) AS a, last(k) OVER (PARTITION BY g ORDER BY o) AS b, first(k ORDER BY o DESC) OVER (PARTITION BY g) AS c, last(s) OVER (ORDER BY g, o ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS d, first(s) OVER (PARTITION BY g ORDER BY o DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS e FROM t ORDER BY g, o",
        "SELECT g, first({'k': k, 's': s} ORDER BY o DESC) AS a, last([o, k] ORDER BY o) AS b FROM t GROUP BY g ORDER BY g",
    ];

    /// <summary>
    /// The edges of the managed engine's kernels, over the tables txt, num, days, units and casts: run by Inazuma.Tests alone
    /// (the Polars backend is not held to them).
    /// </summary>
    public static TheoryData<string> Kernels =>
    [
        // Floating numbers with NaN and the infinities (roots and logarithms of what has them); the remainder of decimals of two scales and of both signs.
        "SELECT f, floor(f) AS a, ceil(f) AS b, trunc(f) AS c FROM num ORDER BY f, i",
        "SELECT f, sqrt(f) AS a, cbrt(f) AS b FROM num WHERE NOT f < 0 OR f IS NULL ORDER BY f, i",
        "SELECT f, exp(f) AS a, ln(f) AS b, log10(f) AS c, log2(f) AS d, log(f) AS e, log(3, f) AS g FROM num WHERE f > 0 OR f IS NULL ORDER BY f, i",
        "SELECT f, power(f, 2) AS a, pow(2, f) AS b, pow(f, f) AS c, pow(f, 0.5) AS d FROM num ORDER BY f, i",
        "SELECT f, sin(f) AS a, cos(f) AS b, tan(f) AS c, atan(f) AS d, atan2(f, 2) AS e, atan2(1, f) AS g FROM num WHERE abs(f) < 1000 OR isnan(f) ORDER BY f, i",
        "SELECT f, asin(f / 10) AS a, acos(f / 10) AS b, sinh(f) AS c, cosh(f) AS d, tanh(f) AS e FROM num WHERE abs(f) < 1000 ORDER BY f, i",
        "SELECT v, v % 2 AS a, mod(v, 0.7) AS b, v % CAST(i AS DECIMAL(4,0)) AS c, mod(v, -1.1) AS d FROM num WHERE i <> 0 ORDER BY v",
        "SELECT v, floor(v) AS a, ceil(v) AS b, trunc(v) AS c FROM num ORDER BY v",
        // Each value once over a running frame, which holds it from the first row it is in.
        "SELECT g, o, sum(DISTINCT o % 3) OVER (PARTITION BY g ORDER BY o) AS a, count(DISTINCT k) OVER (ORDER BY g, o) AS b, avg(DISTINCT k) OVER (ORDER BY o) AS c, stddev(DISTINCT o) OVER (ORDER BY g, o ROWS UNBOUNDED PRECEDING) AS e, sum(DISTINCT o) OVER (ORDER BY g, o ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS f, count(DISTINCT s) OVER (ORDER BY o DESC) AS h FROM t ORDER BY g, o",
        // The median and quantiles among NaN and the infinities (NaN the largest), and a quantile that is one of the values where a double does not hold them all.
        "SELECT median(f) AS a, quantile_cont(f, 0.9) AS b, quantile_cont(f, 0.1) AS c, quantile_cont(f, 0.05) AS c2, quantile_cont(f, 0.95) AS c3, quantile_disc(f, 0.95) AS d, quantile_disc(f, 1) AS e, quantile_disc(f, 0) AS g, quantile_cont(f, 0.5) FILTER (WHERE abs(f) < 1000) AS h FROM num",
        "SELECT i % 3 AS g, median(f) AS a, quantile_disc(v, 0.5) AS b, quantile_disc(i, 0.34) AS c, median(v) AS d, count(*) AS n FROM num GROUP BY i % 3 ORDER BY g",
        "SELECT quantile_disc(CAST(i AS BIGINT) * 1000000000000000001, 0.5) AS a, percentile_disc(0.75) WITHIN GROUP (ORDER BY CAST(i AS BIGINT) * 1000000000000000001) AS b, quantile_disc(CAST(v AS DECIMAL(38, 20)), 0.3) AS c FROM num",
        "SELECT i, quantile_disc(CAST(i AS BIGINT) * 1000000000000000001, 0.5) OVER (PARTITION BY i % 2) AS a, quantile_cont(f, 0.25) OVER () AS b FROM num ORDER BY i",
        // Dates and times before 1970 and before 1900, in seconds, milliseconds, microseconds and nanoseconds; months added at a month's end.
        "SELECT d, year(d) AS a, quarter(d) AS b, month(d) AS c, day(d) AS e, dayofweek(d) AS g, dayofyear(d) AS h, date_part('isodow', d) AS i FROM days ORDER BY d",
        "SELECT ts, year(ts) AS a, quarter(ts) AS b, month(ts) AS c, day(ts) AS e, dayofweek(ts) AS g, dayofyear(ts) AS h, hour(ts) AS i, minute(ts) AS j, second(ts) AS k FROM days ORDER BY ts",
        "SELECT d, hour(d) AS a, minute(d) AS b, second(d) AS c FROM days ORDER BY d",
        "SELECT us, month(s) AS a, day(ms) AS b, hour(s) AS c, minute(ms) AS d, second(s) AS e, dayofyear(ms) AS f, dayofweek(s) AS g FROM units ORDER BY us",
        "SELECT ts, v, month(ts) AS a, hour(ts) AS b, minute(ts) AS c, second(ts) AS e, CAST(ts AS DATE) AS f FROM n ORDER BY v",
        "SELECT d, date_trunc('year', d)::DATE AS a, date_trunc('quarter', d)::DATE AS b, date_trunc('month', d)::DATE AS c, date_trunc('week', d)::DATE AS e FROM days ORDER BY d",
        "SELECT ts, date_trunc('year', ts) AS a, date_trunc('quarter', ts) AS b, date_trunc('month', ts) AS c, date_trunc('week', ts) AS e, date_trunc('day', ts) AS f, date_trunc('hour', ts) AS g, date_trunc('minute', ts) AS h, date_trunc('second', ts) AS i FROM days ORDER BY ts",
        "SELECT ts, v, date_trunc('day', ts) AS a, date_trunc('hour', ts) AS b, date_trunc('second', ts) AS c, date_trunc('month', ts) AS e FROM n ORDER BY v",
        // Buckets of times of seconds, milliseconds and nanoseconds: of parts of a second, which some do not hold, too.
        "SELECT d, ts, time_bucket(INTERVAL '3 days', d) AS a, time_bucket(INTERVAL '5 months', d) AS b, time_bucket(INTERVAL '36 hours', ts) AS c, time_bucket(INTERVAL '25 years', ts) AS e, time_bucket(INTERVAL '11 minutes', ts, TIMESTAMP '1901-02-03 04:05:06.7') AS f FROM days ORDER BY d, ts",
        "SELECT us, time_bucket(INTERVAL '7 minutes', s) AS a, time_bucket(INTERVAL '250 milliseconds', ms) AS b, time_bucket(INTERVAL '300 microseconds', ms) AS c, time_bucket(INTERVAL '1500 milliseconds', s) AS d, time_bucket(INTERVAL '1 day', s, INTERVAL '1 millisecond') AS e, time_bucket(INTERVAL '2 months', ms) AS f FROM units ORDER BY us",
        "SELECT ts, v, time_bucket(INTERVAL '90 seconds', ts) AS a, time_bucket(INTERVAL '1 week', ts) AS b, time_bucket(INTERVAL '1 month', ts) AS c, time_bucket(INTERVAL '1 day', ts, INTERVAL '1 hour') AS e FROM n ORDER BY v",
        "SELECT d, date_diff('day', d, DATE '2024-03-15') AS a, date_diff('month', d, DATE '2024-03-15') AS c, date_diff('quarter', d, DATE '2024-03-15') AS e, date_diff('year', d, DATE '2024-03-15') AS f, date_diff('week', d, DATE '2024-03-15') AS g FROM days ORDER BY d",
        "SELECT ts, date_diff('hour', ts, TIMESTAMP '2024-03-01 00:30:00') AS a, date_diff('minute', ts, TIMESTAMP '2024-03-01 00:30:00') AS b, date_diff('second', ts, TIMESTAMP '2024-03-01 00:30:00') AS c, date_diff('day', ts, TIMESTAMP '2024-03-01 00:30:00') AS e, date_diff('month', ts, TIMESTAMP '2024-03-01 00:30:00') AS f FROM days ORDER BY ts",
        "SELECT d, last_day(d) AS a, last_day(ts) AS b FROM days ORDER BY d",
        "SELECT d, CAST(d + INTERVAL 1 MONTH AS DATE) AS a, CAST(d - INTERVAL 1 MONTH AS DATE) AS b, CAST(d + INTERVAL 1 YEAR AS DATE) AS c, CAST(d + INTERVAL 13 MONTH AS DATE) AS e, d + 30 AS f FROM days ORDER BY d",
        "SELECT d, CAST(d + INTERVAL 1 DAY AS DATE) AS a, CAST(d - INTERVAL 40 DAY AS DATE) AS b, CAST(last_day(d) + INTERVAL 1 DAY AS DATE) AS c, CAST(CASE WHEN month(d) > 2 THEN d + INTERVAL 7 DAY END AS DATE) AS e, max(d + INTERVAL 1 DAY) OVER ()::DATE AS f, ts + INTERVAL 2 DAY AS g FROM days WHERE d - INTERVAL 1 DAY < DATE '2100-01-01' ORDER BY d + INTERVAL 1 DAY",
        "SELECT ts, CAST(ts AS DATE) AS a, CAST(d AS TIMESTAMP) AS b FROM days ORDER BY ts",
        "SELECT d, EXTRACT(MONTH FROM d) AS a, EXTRACT(DAY FROM ts) AS b, EXTRACT(DOW FROM d) AS c, EXTRACT(DOY FROM ts) AS e, EXTRACT(HOUR FROM ts) AS f, EXTRACT(QUARTER FROM d) AS g FROM days ORDER BY d",
        // Text with characters of several bytes, of several code points (an accent of its own, an emoji of three people) and of more than a view holds.
        "SELECT s, trim(s) AS a, ltrim(s) AS b, rtrim(s) AS c, trim(s, 'x') AS d, ltrim(s, 'x ') AS e, rtrim(s, 'xc') AS f, trim(s, 'トaé ') AS g FROM txt ORDER BY s",
        "SELECT s, replace(s, 'b', 'ZZ') AS a, replace(s, 'ö', '') AS b, replace(s, 'a b', '$1') AS c, replace(s, '.', '\\') AS d, replace(s, 'xx', 'a rather long replacement text') AS e FROM txt ORDER BY s",
        "SELECT s, reverse(s) AS a FROM txt ORDER BY s",
        "SELECT s, character_length(s) AS a FROM txt ORDER BY s",
        "SELECT s, lpad(s, 9, '*') AS a, rpad(s, 9, '-') AS b, lpad(s, 3, 'é') AS c, rpad(s, 0, 'x') AS d, lpad(s, 20, 'の') AS e FROM txt ORDER BY s",
        // Positions and parts.
        "SELECT s, strpos(s, 'b') AS a, instr(s, 'ö') AS b, strpos(s, '') AS c, strpos(s, 'a b') AS d, strpos(s, 'のテ') AS e, strpos(s, '.') AS f, POSITION('b a' IN s) AS g FROM txt ORDER BY s",
        "SELECT s, split_part(s, ' ', 1) AS a, split_part(s, ' ', 2) AS b, split_part(s, 'b', 9) AS c, split_part(s, 'xx', 2) AS d, split_part(s, '.', 3) AS e FROM txt ORDER BY s",
        // Values as text: decimals with all their places, integers, truths, dates, times in every unit (the fraction of a second without zeros at its end), floating numbers.
        "SELECT v, i, CAST(v AS VARCHAR) AS a, CAST(i AS VARCHAR) AS b, CAST(i > 0 AS VARCHAR) AS c, CAST(CAST(i AS BIGINT) * 1000000000000000001 AS VARCHAR) AS d, CAST(CAST(v AS DECIMAL(38, 20)) AS VARCHAR) AS e, i::SMALLINT::VARCHAR || '!' AS g FROM num ORDER BY v, i",
        "SELECT f, CAST(f AS VARCHAR) AS a, CAST(CAST(f AS REAL) AS VARCHAR) AS b, CAST(f * 1e20 AS VARCHAR) AS c, CAST(f / 3 AS VARCHAR) AS d FROM num WHERE abs(f) < 1000 ORDER BY f, i",
        "SELECT d, CAST(d AS VARCHAR) AS a, CAST(ts AS VARCHAR) AS b, CAST(d AS VARCHAR) || ' / ' || CAST(ts AS VARCHAR) AS c FROM days ORDER BY d",
        "SELECT us, CAST(s AS VARCHAR) AS a, CAST(ms AS VARCHAR) AS b, CAST(us AS VARCHAR) AS c FROM units ORDER BY us",
        "SELECT v, CAST(ts AS VARCHAR) AS a FROM n ORDER BY v",
        // Text as values, null where it is none (TRY_CAST): whole numbers (also written with a point or an exponent), decimals, floating numbers, truths, dates and times.
        "SELECT s, TRY_CAST(s AS INTEGER) AS a, TRY_CAST(s AS BIGINT) AS b, TRY_CAST(s AS SMALLINT) AS c FROM casts WHERE s IS NULL OR s NOT LIKE '%.5%' ORDER BY s",
        "SELECT s, TRY_CAST(s AS DECIMAL(7,2)) AS a, TRY_CAST(s AS DOUBLE) AS b, TRY_CAST(s AS REAL) AS c, TRY_CAST(s AS BOOLEAN) AS d FROM casts ORDER BY s",
        "SELECT s, TRY_CAST(s AS DATE) AS a, TRY_CAST(s AS TIMESTAMP) AS b FROM casts WHERE s IS NULL OR s NOT LIKE '%nf%' ORDER BY s", // (DuckDB has dates named infinity)
        // CAST of text that converts, and in the branch of a CASE that only such text reaches.
        "SELECT s, CAST(s AS INTEGER) AS a, CAST(s AS DECIMAL(9,2)) AS b, CAST(s AS DOUBLE) AS c, CAST(s AS BIGINT) + 1 AS d FROM casts WHERE s IN ('12', ' 7 ', '+5', '-3', '1e3', '00012', '1.0') ORDER BY s",
        "SELECT s, CASE WHEN s LIKE '2024-02-29%' THEN CAST(s AS TIMESTAMP) END AS a, CASE WHEN s LIKE '2024-02-29%' OR s LIKE '0401%' THEN CAST(s AS DATE) END AS b, CASE WHEN s IN ('t', 'F', 'TRUE') THEN CAST(s AS BOOLEAN) END AS c FROM casts WHERE s <> '2024-02-30' ORDER BY s",
        // Whether every or any condition holds: over groups, a table, no rows and windows.
        "SELECT g, bool_and(k > 1) AS a, bool_or(k > 1) AS b, bool_and(o < 3) AS c, bool_or(k IS NULL) AS e FROM t GROUP BY g ORDER BY g",
        "SELECT bool_and(k > 1) AS a, bool_or(k > 1) AS b, bool_and(o < 9) AS c FROM t",
        "SELECT bool_and(k > 5) AS b, bool_or(k > 5) AS c FROM t WHERE o > 9",
        "SELECT g, o, bool_or(k IS NULL) OVER (PARTITION BY g) AS a, bool_and(k > 1) OVER (PARTITION BY g) AS b, bool_and(o < 3) OVER () AS c FROM t ORDER BY g, o",
    ];

    /// <summary>
    /// Distances, similarities and products of two lists of numbers taken as vectors (short ones and longer than any register, one with a NaN, one without
    /// items, a NULL one: those two written out, as DuckDB fails for them where it has read them from Parquet; the similarity
    /// that is NaN, of a NaN or of zeros, is -1 to DuckDB: not asked for here): of two columns, of a column and one written out, by the functions' names and by their operators.
    /// </summary>
    public static TheoryData<string> Vectors =>
    [
        "SELECT id, list_distance(f, f) AS a, list_cosine_similarity(f, f) AS b, list_cosine_distance(f, f) AS c, list_inner_product(f, f) AS e, list_dot_product(f, f) AS h, list_negative_inner_product(f, f) AS j, list_negative_dot_product(f, f) AS k FROM vectors ORDER BY id",
        "SELECT id, list_distance(d, list_reverse(d)) AS a, list_cosine_similarity(d, list_reverse(d)) AS b, list_cosine_distance(d, list_reverse(d)) AS c, list_inner_product(d, list_reverse(d)) AS e, list_negative_inner_product(d, list_reverse(d)) AS h FROM vectors WHERE id <> 8 ORDER BY id",
        // Of FLOAT and DOUBLE items, and of whole numbers: a DOUBLE.
        "SELECT id, list_distance(f, d) AS a, f <-> d AS b, CASE WHEN id <> 8 THEN d <=> f END AS c, list_distance(list_transform(f, x -> 2), f) AS e FROM vectors ORDER BY id",
        "SELECT id, list_distance(a, list_reverse(a)) AS a, list_inner_product(a, a) AS b, list_cosine_similarity(a, list_reverse(a)) AS c, list_distance(a, a || []) AS e, list_cosine_distance(d, a) AS h FROM (VALUES (1, [3, 1, 2], [0.5, 1.25, -2.0]), (2, NULL, NULL), (3, []::INTEGER[], []::DECIMAL(3,2)[])) v(id, a, d) ORDER BY id",
        // One written out: of a list's type and of a fixed size's, on either side; decimals, whole numbers, negative ones.
        "SELECT id, list_distance(f, [0.1, -0.5, 2]::FLOAT[]) AS a, list_distance([1, 2, 3], f) AS b, list_cosine_distance(f, [1e-3, 2.5, -1]) AS c, f <-> [0.1, 0.2, 0.3] AS e, [0.1, 0.2, 0.3]::FLOAT[] <=> f AS h FROM (SELECT * FROM vectors WHERE len = 3) x ORDER BY id",
        "SELECT id, array_distance(v, [0.1, 0.2, 0.3]::FLOAT[3]) AS a, array_cosine_similarity(v, [3, 2, 1]::FLOAT[3]) AS b, array_cosine_distance([1, 0, 0]::FLOAT[3], v) AS c, array_inner_product(v, v) AS e, array_dot_product(v, v) AS h, array_negative_inner_product(v, v) AS j, array_negative_dot_product(v, v) AS k, v <-> [1, 1, 1]::FLOAT[3] AS l, v <=> v AS m FROM (SELECT id, [id * 0.5, id % 3, 1.25]::FLOAT[3] AS v FROM arrays) x ORDER BY id",
        "SELECT id, array_distance(v, [0.1, 0.2]::DOUBLE[2]) AS a FROM (SELECT id, [id * 0.5, id % 3]::DOUBLE[2] AS v FROM arrays) x ORDER BY id",
        // Vectors of zeros, two written out, a NULL one.
        "SELECT id, list_inner_product(f, [0, 0, 0]::FLOAT[]) AS a, list_distance([0.0, 0.0], [0.0, 0.0]) AS b, list_distance([1.0, 2.0], [4.0, 6.0]) AS c, list_inner_product(f, NULL::FLOAT[]) AS e, list_distance(NULL::DOUBLE[], NULL::DOUBLE[]) AS h FROM (SELECT * FROM vectors WHERE len = 3) x ORDER BY id",
        // As tight as ||: looser than arithmetic, tighter than a comparison.
        "SELECT id, f || [] <-> f AS a, f <-> d < 3 AS b, 1 - (f <=> f) AS c, 2 * (f <-> d) + 1 AS e, f <-> d IS NULL AS h FROM vectors ORDER BY id",
        // The nearest, the pairs within a distance, the least distance of each group.
        "SELECT id, array_distance(v, [1.0, 2.0, 1.0]::FLOAT[3]) AS a FROM (SELECT id, [id * 0.5, id % 3, 1.25]::FLOAT[3] AS v FROM arrays) x ORDER BY v <-> [1.0, 2.0, 1.0]::FLOAT[3], id LIMIT 3",
        "SELECT x.id AS a, y.id AS b, x.f <-> y.f AS c FROM (SELECT * FROM vectors WHERE len = 3) x JOIN (SELECT * FROM vectors WHERE len = 3) y ON x.id < y.id AND x.f <-> y.f < 4 ORDER BY 1, 2",
        // To the vector of another row, or of each of some: from one row, from several, where a row has none, over a second join and an UNNEST, given out too.
        "SELECT x.id, list_distance(x.f, y.f) AS a FROM (SELECT * FROM vectors WHERE len = 3) x CROSS JOIN (SELECT f FROM vectors WHERE id = 9) y ORDER BY a, x.id",
        "SELECT x.id AS a, y.id AS b, x.f <-> y.f AS c, x.f <-> y.d AS e, array_distance(x.f::FLOAT[3], y.f::FLOAT[3]) AS h, y.f AS j FROM (SELECT * FROM vectors WHERE len = 3) x CROSS JOIN (SELECT * FROM vectors WHERE len = 3) y ORDER BY 1, 2",
        "SELECT x.id AS a, y.id AS b, array_distance(TRY_CAST(x.f AS FLOAT[3]), TRY_CAST(y.f AS FLOAT[3])) AS c FROM vectors x CROSS JOIN vectors y ORDER BY 1, 2",
        "SELECT x.id, x.f <-> y.f AS a, list_inner_product(y.f, y.f) AS b FROM vectors x LEFT JOIN (SELECT * FROM vectors WHERE len > 5) y ON x.id = y.id ORDER BY x.id",
        "SELECT x.id AS a, y.id AS b, z.id AS c, (x.f <-> y.f) + (y.f <-> z.f) AS e FROM (SELECT * FROM vectors WHERE len = 3) x CROSS JOIN (SELECT * FROM vectors WHERE len = 3) y JOIN vectors z ON z.id = y.id + 1 AND z.len = 3 WHERE x.f <-> y.f < 4 ORDER BY 1, 2, 3",
        "SELECT x.id AS a, n, x.f <-> y.f AS b FROM (SELECT * FROM vectors WHERE len = 3) x CROSS JOIN (SELECT f FROM vectors WHERE id = 1) y, UNNEST([1, x.id]) u(n) ORDER BY 1, 2",
        // In a function of a list's items, to a vector of the row, of the row of another table, and to the item of the list around it.
        "SELECT id, list_transform([f, d::FLOAT[], list_reverse(f)], x -> x <-> f) AS a, len(list_filter([f, list_reverse(f)], x -> x <-> d < 3)) AS b FROM vectors ORDER BY id",
        "SELECT x.id AS a, y.id AS b, list_transform([x.f, list_reverse(x.f)], v -> v <-> y.f) AS c, x.f <-> y.f AS e FROM (SELECT * FROM vectors WHERE len = 3) x CROSS JOIN (SELECT * FROM vectors WHERE len = 3) y ORDER BY 1, 2",
        "SELECT len % 2 AS g, min(f <-> f) AS a, max(list_inner_product(f, f)) AS b FROM vectors WHERE len > 0 GROUP BY len % 2 ORDER BY g",
        "SELECT id, CASE WHEN len = 3 THEN f <-> [1.0, 2.0, 3.0]::FLOAT[] ELSE -1 END AS a FROM vectors WHERE id IN (1, 6, 9, 10) ORDER BY id",
    ];
}
