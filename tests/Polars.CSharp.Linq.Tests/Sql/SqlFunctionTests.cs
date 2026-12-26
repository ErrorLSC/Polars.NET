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
    [Theory]
    [MemberData(nameof(SqlCases.Functions), MemberType = typeof(SqlCases))]
    public void Gives_DuckDBs_rows(string sql)
    {
        var (dir, catalog) = SqlEndToEndTests.Data.Value;
        var expected = SqlOracle.DuckDbRows(dir, sql);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = SqlOracle.Difference(expected, actual);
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
