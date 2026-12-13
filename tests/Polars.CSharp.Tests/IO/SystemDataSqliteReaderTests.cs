#nullable enable
using System.Data.SQLite;

namespace Polars.CSharp.Tests;

/// <summary>
/// System.Data.SQLite types a column by its declaration, and SQLite stores what it is given: values the declared type
/// cannot hold are read whole, or refused with the column's name, never changed.
/// </summary>
public sealed class SystemDataSqliteReaderTests : IDisposable
{
    private readonly SQLiteConnection _connection = new("Data Source=:memory:");

    public SystemDataSqliteReaderTests() => _connection.Open();

    public void Dispose() => _connection.Dispose();

    private DataFrame Read(string type, string values)
    {
        using var command = _connection.CreateCommand();
        command.CommandText = $"DROP TABLE IF EXISTS t; CREATE TABLE t (v {type}); INSERT INTO t VALUES {values}; SELECT v FROM t ORDER BY rowid";
        using var reader = command.ExecuteReader();
        return DataFrame.ReadDatabase(reader);
    }

    [Theory]
    [InlineData("INT", 3000000000L)]
    [InlineData("SMALLINT", 70000L)]
    [InlineData("TINYINT", -300L)]
    [InlineData("INTEGER", long.MinValue)]
    [InlineData("BIGINT", long.MaxValue)]
    public void Integers_AreReadWhole_WhateverTheirDeclaredWidth(string type, long value)
    {
        using var df = Read(type, $"(1), (NULL), ({value})");
        Assert.Equal("i64", df["v"].DataType.ToString());
        Assert.Equal(1L, df["v"][0]);
        Assert.Null(df["v"][1]);
        Assert.Equal(value, df["v"][2]);
    }

    [Theory]
    [InlineData("REAL")]
    [InlineData("FLOAT")]
    [InlineData("SINGLE")]
    public void Reals_KeepTheirDigits(string type)
    {
        using var df = Read(type, "(0.30000000000000004)");
        Assert.Equal("f64", df["v"].DataType.ToString());
        Assert.Equal(0.30000000000000004, df["v"][0]);
    }

    [Theory]
    [InlineData("INTEGER", "(3), (2.75)", "read as int64")]
    [InlineData("INT", "(3), ('abc')", "read as int64")]
    [InlineData("DATE", "('2025-07-18'), ('1234-05-00')", "1234-05-00")]
    public void OtherValues_AreRefused_NamingTheColumn(string type, string values, string named)
    {
        var refusal = Assert.ThrowsAny<Exception>(() => Read(type, values));
        Assert.Contains("Column 'v'", refusal.Message);
        Assert.Contains(named, refusal.Message);
    }
}
