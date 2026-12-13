#nullable enable
using System.Data;
using System.Numerics;

namespace Polars.CSharp.Tests;

/// <summary>
/// 128-bit integers and BigIntegers of an ADO.NET reader (DuckDB gives a HUGEINT, its integer sums among them, as a
/// BigInteger) are 128-bit integer columns; they were a struct of BigInteger's properties, the value lost.
/// </summary>
public class WideIntegerReaderTests
{
    public sealed record Big(BigInteger Value, BigInteger? Maybe, List<BigInteger> Many);

    private static DataTable Table(Type type, params object?[] values)
    {
        var table = new DataTable();
        table.Columns.Add("v", type);
        foreach (object? value in values) table.Rows.Add(value ?? DBNull.Value);
        return table;
    }

    [Fact]
    public void BigIntegers_AreInt128()
    {
        using var reader = Table(typeof(BigInteger), null, (BigInteger)3, (BigInteger)Int128.MaxValue, (BigInteger)Int128.MinValue).CreateDataReader();
        using var df = DataFrame.ReadDatabase(reader, batchSize: 2); // the null and the values across batches
        Assert.Equal("i128", df.Schema["v"].ToString());
        Assert.Null(df["v"].GetValue<Int128?>(0));
        Assert.Equal((Int128)3, df["v"].GetValue<Int128>(1));
        Assert.Equal(Int128.MaxValue, df["v"].GetValue<Int128>(2));
        Assert.Equal(Int128.MinValue, df["v"].GetValue<Int128>(3));
    }

    [Fact]
    public void Int128AndUInt128_AreThemselves()
    {
        using (var reader = Table(typeof(Int128), Int128.MinValue, null).CreateDataReader())
        using (var df = DataFrame.ReadDatabase(reader))
        {
            Assert.Equal("i128", df.Schema["v"].ToString());
            Assert.Equal(Int128.MinValue, df["v"].GetValue<Int128>(0));
        }
        using (var reader = Table(typeof(UInt128), UInt128.MaxValue, null).CreateDataReader())
        using (var df = DataFrame.ReadDatabase(reader))
        {
            Assert.Equal("u128", df.Schema["v"].ToString());
            Assert.Equal(UInt128.MaxValue, df["v"].GetValue<UInt128>(0));
        }
    }

    [Fact]
    public void Lists_OfBigIntegers()
    {
        using var reader = Table(typeof(List<BigInteger>), new List<BigInteger> { 1, -2 }, null).CreateDataReader();
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal("list[i128]", df.Schema["v"].ToString());
        using var items = df["v"].Explode();
        Assert.Equal((Int128)(-2), items.GetValue<Int128>(1));
    }

    [Fact]
    public void Scans_GiveInt128_Empty_Too()
    {
        using var scan = LazyFrame.ScanDatabase(() => Table(typeof(BigInteger), (BigInteger)7).CreateDataReader());
        using var df = scan.Collect();
        Assert.Equal("i128", df.Schema["v"].ToString());
        Assert.Equal((Int128)7, df["v"].GetValue<Int128>(0));

        using var none = Table(typeof(BigInteger)).CreateDataReader();
        using var empty = DataFrame.ReadDatabase(none);
        Assert.Equal("i128", empty.Schema["v"].ToString());
    }

    [Fact]
    public void AValueBeyondInt128_IsRefused_NamingItsColumn()
    {
        using var reader = Table(typeof(BigInteger), BigInteger.One << 127).CreateDataReader();
        var refusal = Assert.ThrowsAny<Exception>(() => DataFrame.ReadDatabase(reader));
        Assert.Contains("Column 'v'", refusal.Message);
        Assert.Contains("does not fit a signed 128-bit integer", refusal.Message);
    }

    [Fact]
    public void Records_WithBigIntegers_RoundTrip()
    {
        Big[] rows = [new(BigInteger.Pow(2, 100), null, [1, 2]), new(-5, 6, [])];
        using var df = DataFrame.From(rows);
        Assert.Equal("i128", df.Schema["Value"].ToString());
        Assert.Equal("list[i128]", df.Schema["Many"].ToString());
        Big[] read = [.. df.Rows<Big>()];
        for (int i = 0; i < rows.Length; i++)
        {
            Assert.Equal(rows[i].Value, read[i].Value);
            Assert.Equal(rows[i].Maybe, read[i].Maybe);
            Assert.Equal(rows[i].Many, read[i].Many);
        }
    }

    [Fact]
    public void AsDataReader_GivesBigIntegers_WhenAsked()
    {
        using var df = DataFrame.From<Wide>([new(Int128.MaxValue, UInt128.MaxValue), new(null, 1)]);
        using var reader = df.AsDataReader(typeOverrides: new() { ["Signed"] = typeof(BigInteger), ["Unsigned"] = typeof(BigInteger) });
        Assert.True(reader.Read());
        Assert.Equal(typeof(BigInteger), reader.GetFieldType(0));
        Assert.Equal((BigInteger)Int128.MaxValue, reader.GetValue(0));
        Assert.Equal((BigInteger)UInt128.MaxValue, reader.GetFieldValue<BigInteger>(1));
        Assert.True(reader.Read());
        Assert.True(reader.IsDBNull(0));
    }

    public sealed record Wide(Int128? Signed, UInt128 Unsigned);
}
