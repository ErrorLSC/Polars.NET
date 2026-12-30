#nullable enable
using Kaminari.Samidare.Sql;
using Polars.NET.Core.Linq.Backend;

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
    [Theory]
    [MemberData(nameof(SqlCases.Functions), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Unpivots), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Pivots), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.AsOfJoins), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Arrays), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.PartitionLists), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Series), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Vectors), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Unsigned), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Structs), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.NestedValues), MemberType = typeof(SqlCases))]
    public void Gives_DuckDBs_rows(string sql)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = SqlOracle.DuckDbRows(dir, sql);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = SqlOracle.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    /// The same where DuckDB needs another text for it.
    [Theory]
    [MemberData(nameof(SqlCases.WrittenOtherwiseForDuckDB), MemberType = typeof(SqlCases))]
    public void Gives_the_rows_of_DuckDBs_text(string sql, string forDuckDb)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        Assert.Null(SqlOracle.Difference(SqlOracle.DuckDbRows(dir, forDuckDb), TpcdsSqlResultTests.Run(catalog, sql)));
    }

    /// Lists of decimals of 2 and 10 places in one list are of what holds both, as numbers beside one another are; a value of 29 digits stays whole.
    [Theory]
    [InlineData("[[v], [CAST(1 AS DECIMAL(38, 10))]][1][1]")]
    [InlineData("([v] || [CAST(1 AS DECIMAL(38, 10))])[1]")]
    [InlineData("(CASE WHEN v > 0 THEN [v] ELSE [CAST(1 AS DECIMAL(38, 10))] END)[1]")]
    public void Lists_of_large_decimals_keep_their_values(string value)
    {
        var rows = TpcdsSqlResultTests.Run(SqlEndToEndTests.Data.Value.Catalog, $"SELECT {value} AS a FROM (SELECT CAST('79228162514264337593543950335' AS DECIMAL(38, 2)) AS v) x");
        Assert.Equal(decimal.MaxValue, Assert.Single(rows)[0]);
    }

    /// Lists of two fixed sizes meet as lists of any (DuckDB fails), so that none of them are equal; one of another size than it is cast to fails, where it is reached.
    [Fact]
    public void Lists_of_fixed_sizes()
    {
        static List<object?[]> Run(string sql) => TpcdsSqlResultTests.Run(SqlEndToEndTests.Data.Value.Catalog, sql);
        var row = Assert.Single(Run("SELECT x = y AS a, len(CASE WHEN x[1] = 1 THEN y ELSE x END) AS b, len([x, y][2]) AS c, len(coalesce(x, y)) AS d FROM (SELECT CAST([1, 2] AS INTEGER[2]) AS x, CAST([1, 2, 3] AS INTEGER[3]) AS y) t"));
        Assert.Equal([false, 3L, 3L, 2L], row);
        Assert.Equal([1L, 0L, 2L], Assert.Single(Run("SELECT len(z[2]) AS a, len(z[2][1]) AS b, len(z[1][1]) AS c FROM (SELECT [[CAST([1, 2] AS INTEGER[2])], [[]]] AS z) t")));
        Assert.ThrowsAny<Exception>(() => Run("SELECT CAST(a AS INTEGER[2]) AS a FROM arrays"));
        Assert.All(Run("SELECT len(a) AS n, len(CASE WHEN len(a) = 2 THEN CAST(a AS BIGINT[2]) END) AS m FROM arrays"), static r => Assert.Equal(r[0] is 2L ? 2L : null, r[1]));
        Assert.Equal([[1], [2], [3], [4]], Run("SELECT x FROM (SELECT CAST([1, 2] AS INTEGER[2]) AS v UNION ALL SELECT CAST([3, 4] AS INTEGER[2])) t, UNNEST(v) u(x) ORDER BY x"));
    }

    /// <summary>
    /// Structs where the frontend takes more than DuckDB, or something else: a quoted name matches exactly, which tells two fields apart that differ by
    /// case; the fields of a field (`s.n.*`), and of a SELECT item in ORDER BY; what a struct does not meet a cast makes meet.
    /// </summary>
    [Fact]
    public void Structs_of_our_own()
    {
        void Gives(List<object?[]> expected, string sql) => Assert.Null(SqlOracle.Difference(expected, TpcdsSqlResultTests.Run(SqlEndToEndTests.Data.Value.Catalog, sql)));
        Gives([[1, 1.50m, new DateOnly(2024, 2, 29)], [2, null, null]], "SELECT id, s.n.* FROM structs WHERE id < 3 ORDER BY id");
        Gives([[1, 1], [1, 2], [2, 0]], "SELECT structs.k.* FROM structs WHERE k IS NOT NULL GROUP BY k ORDER BY 1, 2");
        Gives([[3], [2], [1]], "SELECT o FROM (SELECT {'v': o} AS r, o FROM t WHERE g = 1) q ORDER BY r.v DESC");
        Gives([[new object?[] { 3 }], [new object?[] { 2 }], [new object?[] { 1 }]], "SELECT {'v': o} AS r FROM t WHERE g = 1 ORDER BY r.v DESC");
        Gives([[true]], "SELECT CAST({'y': 1, 'x': 2} AS STRUCT(x INTEGER, y INTEGER)) = {'x': 2, 'y': 1}");
        // A null inside is the smallest, as in a map; a whole one is where the sort says.
        Gives([[2], [3], [1], [4]], "SELECT x FROM (VALUES (1, {'a': 1}), (2, {'a': NULL}), (3, {'a': -5}), (4, NULL)) v(x, r) ORDER BY r NULLS LAST");
        Gives([[1], [3], [2], [4]], "SELECT x FROM (VALUES (1, {'a': 1}), (2, {'a': NULL}), (3, {'a': -5}), (4, NULL)) v(x, r) ORDER BY r DESC");
    }

    /// A struct a subquery gives, read field by field. (Inazuma takes no struct as the value of a subquery yet.)
    [Fact]
    public void A_struct_of_a_subquery()
    {
        const string Sql = "SELECT CAST((SELECT k FROM structs WHERE id = 1) AS STRUCT(x BIGINT, y VARCHAR)) AS a, (SELECT k FROM structs WHERE id = 2).y AS b, struct_insert((SELECT k FROM structs WHERE id = 1), z := 1).z AS c";
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        Assert.Null(SqlOracle.Difference(SqlOracle.DuckDbRows(dir, Sql), TpcdsSqlResultTests.Run(catalog, Sql)));
    }

    private enum Color { Red, Green }

    private sealed record Painted(int Id, Color E);

    /// A list of lists of an Enum, which has no Arrow type: the lists are its items, not theirs one behind another.
    [Fact]
    public void Lists_of_lists_of_an_Enum()
    {
        using var frame = DataFrame.From<Painted>([new(1, Color.Red), new(2, Color.Green)]);
        using var lazy = frame.Lazy();
        var catalog = new SqlCatalog();
        catalog.Register("t", PolarsTableSources.OfLazyFrame(lazy.Handle));
        var rows = TpcdsSqlResultTests.Run(catalog, "SELECT len([[E], [E]]) AS n, len([[E], [E]][1]) AS a, len(([[E]] || [[E], [E]])[3]) AS b FROM t");
        Assert.All(rows, static row => Assert.Equal([2L, 1L, 1L], row.Select(static v => Convert.ToInt64(v))));
    }

    /// Lists where the frontend means something else than DuckDB: an item's number below 1 names no item (DuckDB counts
    /// -1 from the end), and a slice's bound below 1 is the list's start (written as a number below 0 it is refused); a NULL item is the smallest, first in a list
    /// sorted upwards (DuckDB: last, unless told otherwise); the distinct items are in the order they first stand in, a
    /// NULL among them (DuckDB: in no order, without it); cardinality and element_at read lists too (DuckDB: maps).
    [Fact]
    public void Lists_where_DuckDB_differs()
    {
        var catalog = SqlEndToEndTests.Data.Value.Catalog;
        var row = Assert.Single(TpcdsSqlResultTests.Run(catalog,
            "SELECT [1, 2, 3][-1] AS a, [1, 2, 3][0:] AS b, [1, 2, 3][i - 5:2] AS c, list_sort([3, NULL, 1]) AS d, list_reverse_sort([3, NULL, 1]) AS e, "
            + "list_distinct([3, 1, NULL, 3, NULL, 1]) AS f, cardinality([1, NULL]) AS g, element_at(['a', 'b'], 2) AS h, element_at([1], 0) AS i, list_slice([1, 2, 3], 2, i - 1) AS j FROM (VALUES (0)) w(i)"));
        object?[] expected =
        [
            null, (int?[])[1, 2, 3], (int?[])[1, 2], (int?[])[null, 1, 3], (int?[])[3, 1, null],
            (int?[])[3, 1, null], 2L, "b", null, (int?[])[],
        ];
        Assert.Null(SqlOracle.Difference([expected], [row]));
        // A list of NULL items alone joins to the empty text, as a list without items does (DuckDB: NULL for the first).
        var joined = Assert.Single(TpcdsSqlResultTests.Run(catalog, "SELECT array_to_string(CAST([NULL, NULL] AS VARCHAR[]), ',') AS a, array_to_string(CAST([] AS VARCHAR[]), ',') AS b, array_to_string(CAST(NULL AS VARCHAR[]), ',') AS c"));
        Assert.Equal(["", "", null], joined);
        // A NULL list concatenated gives NULL, by the function as by || (DuckDB's list_concat passes a NULL list over).
        var concatenated = Assert.Single(TpcdsSqlResultTests.Run(catalog, "SELECT list_concat(a, [1]) AS a, a || [1] AS b, list_concat([1], a, [2]) AS c FROM arrays WHERE id = 3"));
        Assert.All(concatenated, Assert.Null);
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
        // The milliseconds since 1970 are counted down for an instant before it, as date_trunc() does and as a timestamp of
        // nanoseconds is read in microseconds (DuckDB: towards zero, 0);
        // the cotangent of 0 is infinite, as a division by 0.0 is (DuckDB: an error).
        var before = TpcdsSqlResultTests.Run(catalog, "SELECT epoch_ms(TIMESTAMP '1969-12-31 23:59:59.9995') AS a, cot(0.0) AS b, isinf(cot(0.0)) AS c");
        Assert.Equal(-1L, Convert.ToInt64(before[0][0]));
        Assert.Equal(double.PositiveInfinity, Convert.ToDouble(before[0][1]));
        Assert.True((bool)before[0][2]!);
        // A field of NULL is NULL, the epoch a DOUBLE; a name of NULL too.
        var ofNull = Assert.Single(TpcdsSqlResultTests.Run(catalog, "SELECT week(NULL) AS a, epoch(NULL) AS b, dayname(NULL) AS c, epoch_ms(NULL) AS d, isinf(NULL) AS e"));
        Assert.All(ofNull, Assert.Null);
        var unknown = TpcdsSqlResultTests.Run(catalog, "SELECT g, count_if(d > 1) AS n FROM t GROUP BY g ORDER BY g");
        Assert.Equal([2L, 1L, 0L], unknown.Select(row => Convert.ToInt64(row[1])));
        Assert.Null(none[0][1]);
    }
}
