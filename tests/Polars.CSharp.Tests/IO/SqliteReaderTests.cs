#nullable enable
using Microsoft.Data.Sqlite;

namespace Polars.CSharp.Tests;

/// <summary>
/// SQLite types values, not columns, and its provider converts them without a word: what a column holds decides its type
/// (as with SQLite's ADBC driver), and a value is never changed to fit it.
/// </summary>
public sealed class SqliteReaderTests : IDisposable
{
    private const int LookAhead = 10_000;

    private readonly SqliteConnection _connection = new("Data Source=:memory:");

    public SqliteReaderTests() => _connection.Open();

    public void Dispose() => _connection.Dispose();

    private SqliteDataReader Reader(string sql)
    {
        var command = _connection.CreateCommand(); // disposing it would close the reader
        command.CommandText = sql;
        return command.ExecuteReader();
    }

    private SqliteDataReader Table(string type, string values) =>
        Reader($"DROP TABLE IF EXISTS t; CREATE TABLE t (v {type}); INSERT INTO t VALUES {values}; SELECT v FROM t ORDER BY rowid");

    /// <summary>A column of <paramref name="first"/> over the look-ahead, then <paramref name="later"/>.</summary>
    private SqliteDataReader Late(string first, string later) => Reader($"""
        DROP TABLE IF EXISTS t; CREATE TABLE t (v);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {LookAhead}) INSERT INTO t SELECT {first} FROM n;
        INSERT INTO t VALUES ({later}); SELECT v FROM t ORDER BY rowid
        """);

    private static string Text(object? value) => value switch
    {
        null => "null",
        byte[] bytes => "x" + Convert.ToHexString(bytes),
        IFormattable number => number.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
        _ => value.ToString()!,
    };

    private static string Show(DataFrame df) =>
        $"{df["v"].DataType}: {string.Join(", ", Enumerable.Range(0, (int)df.Height).Select(i => Text(df["v"][i])))}";

    [Theory]
    [InlineData("INTEGER", "(3), (2.75)", "f64: 3, 2.75")]
    [InlineData("INTEGER", "(2.75), (3)", "f64: 2.75, 3")]
    [InlineData("INTEGER", "(3), ('abc')", "str: 3, abc")]
    [InlineData("", "(3), ('007')", "str: 3, 007")]
    [InlineData("", "(0.30000000000000004), ('x')", "str: 0.30000000000000004, x")]
    [InlineData("REAL", "(1.5), ('n/a'), (2)", "str: 1.5, n/a, 2")]
    [InlineData("TEXT", "('x'), (x'00FF')", "binary: x78, x00FF")]
    [InlineData("NUMERIC", "(NULL), (0.5), (7)", "f64: null, 0.5, 7")]
    [InlineData("INTEGER", "(NULL), (9007199254740993)", "i64: null, 9007199254740993")]
    [InlineData("INTEGER", "(NULL), (NULL)", "i64: null, null")]
    [InlineData("REAL", "(NULL), (9e999)", "f64: null, Infinity")]
    public void AColumn_HasATypeThatHoldsItsValues(string type, string values, string expected)
    {
        using var reader = Table(type, values);
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal(expected, Show(df));
    }

    [Fact]
    public void AnExpression_WhoseFirstRowIsNull_HasTheTypeOfItsValues()
    {
        using var reader = Reader("SELECT CAST(NULL AS REAL) AS v UNION ALL SELECT 1.5");
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal("f64: null, 1.5", Show(df));
    }

    [Theory]
    [InlineData("3", "4", "i64", "4")]
    [InlineData("3", "4.0", "i64", "4")]
    [InlineData("0.5", "4", "f64", "4")]
    [InlineData("'a'", "4", "str", "4")]
    [InlineData("x'00'", "'a'", "binary", "x61")]
    public void AfterTheLookAhead_AValueTheColumnHolds_IsTaken(string first, string later, string type, string expected)
    {
        using var reader = Late(first, later);
        using var df = DataFrame.ReadDatabase(reader, batchSize: 3_000); // batches end inside and after the look-ahead
        Assert.Equal(LookAhead + 1, df.Height);
        Assert.Equal(type, df["v"].DataType.ToString());
        Assert.Equal(expected, Text(df["v"][LookAhead]));
    }

    [Theory]
    [InlineData("3", "2.75", "the REAL 2.75")]
    [InlineData("3", "'abc'", "the TEXT 'abc'")]
    [InlineData("3", "1e300", "the REAL 1E+300")]
    [InlineData("0.5", "9007199254740993", "the INTEGER 9007199254740993")]
    [InlineData("0.5", "9223372036854775807", "the INTEGER 9223372036854775807")]
    [InlineData("'a'", "x'00'", "a BLOB")]
    [InlineData("NULL", "1.5", "all null")]
    public void AfterTheLookAhead_AnyOtherValue_IsRefused(string first, string later, string named)
    {
        using var reader = Late(first, later);
        var refusal = Assert.ThrowsAny<Exception>(() => DataFrame.ReadDatabase(reader));
        Assert.Contains("Column 'v'", refusal.Message);
        Assert.Contains($"row {LookAhead + 1} holds", refusal.Message);
        Assert.Contains(named, refusal.Message);
    }

    [Theory]
    [InlineData("(x'00'), (1)", "blobs and numbers")]
    public void BlobsAndNumbers_AreRefused(string values, string named)
    {
        using var reader = Table("", values);
        Assert.Contains(named, Assert.ThrowsAny<Exception>(() => DataFrame.ReadDatabase(reader)).Message);
    }

    [Fact]
    public void Scans_HaveTheSameTypes_AndRunAgain()
    {
        using (Table("INTEGER", "(3), (2.75), (NULL)")) { }
        using var scan = LazyFrame.ScanDatabase(() => Reader("SELECT v FROM t ORDER BY rowid"));
        for (int run = 0; run < 2; run++)
        {
            using var df = scan.Collect();
            Assert.Equal("f64: 3, 2.75, null", Show(df));
        }

        using var once = LazyFrame.ScanDatabase(Reader("SELECT v FROM t ORDER BY rowid"));
        using var read = once.Collect();
        Assert.Equal("f64: 3, 2.75, null", Show(read));

        using var reader = Reader("SELECT v FROM t ORDER BY rowid");
        using var buffered = LazyFrame.ScanDatabaseBuffered(reader);
        using var spooled = buffered.Collect();
        Assert.Equal("f64: 3, 2.75, null", Show(spooled));
    }

    [Fact]
    public async Task Batches_ReadAsynchronously_HaveOneType()
    {
        using var reader = Table("INTEGER", "(3), (4), (2.75)");
        List<string> batches = [];
        await foreach (DataFrame batch in reader.ReadDatabaseBatchesAsync(batchSize: 2))
        {
            using (batch) batches.Add(Show(batch));
        }
        Assert.Equal(["f64: 3, 4", "f64: 2.75"], batches);
    }

    [Fact]
    public void NoRows_GiveTheDeclaredTypes()
    {
        using var reader = Reader("CREATE TABLE e (i INTEGER, r REAL, s TEXT, b BLOB); SELECT * FROM e");
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal(0, df.Height);
        Assert.Equal("i64 f64 str binary", string.Join(' ', df.Columns.Select(c => df[c].DataType)));
    }
}
