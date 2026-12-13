#nullable enable
using System.Data;
using System.Reflection;
using Pl = Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>Decimal columns of an ADO.NET reader keep the precision and scale the reader declares.</summary>
public class DeclaredDecimalReaderTests
{
    public sealed record Prices(decimal? Price, decimal Whole);

    [Fact]
    public void TheDeclaredType_IsKept()
    {
        using var df = DataFrame.From<Prices>([new(1.25m, 3m), new(null, -1m)]);
        using var typed = df.WithColumns(Pl.Col("Price").Cast(DataType.Decimal(10, 2)), Pl.Col("Whole").Cast(DataType.Decimal(38, 0)));
        using var reader = typed.AsDataReader(); // its schema table gives them
        using var read = DataFrame.ReadDatabase(reader);
        Assert.Equal("decimal[10,2]", read.Schema["Price"].ToString());
        Assert.Equal("decimal[38,0]", read.Schema["Whole"].ToString());
        Assert.Equal(1.25m, read["Price"].GetValue<decimal>(0));
        Assert.Null(read["Price"].GetValue<decimal?>(1));
        Assert.Equal(-1m, read["Whole"].GetValue<decimal>(1));
    }

    /// <summary>A reader that declares the precision in its type names alone, as Npgsql's does.</summary>
    public class NamedType : DispatchProxy
    {
        private IDataReader _rows = null!;
        private string _name = "";

        public static IDataReader Over(IDataReader rows, string name)
        {
            var reader = Create<IDataReader, NamedType>();
            (((NamedType)(object)reader)._rows, ((NamedType)(object)reader)._name) = (rows, name);
            return reader;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args) => method!.Name switch
        {
            nameof(IDataRecord.GetDataTypeName) => _name,
            nameof(IDataReader.GetSchemaTable) => null,
            _ => method.Invoke(_rows, args),
        };
    }

    [Theory]
    [InlineData("numeric(10, 2)", "decimal[10,2]")]
    [InlineData("numeric(5)", "decimal[5,0]")]
    [InlineData("numeric", "decimal[38,18]")]
    [InlineData("numeric(50, 2)", "decimal[38,18]")]
    public void TheTypeName_DeclaresItToo(string name, string expected)
    {
        var table = new DataTable();
        table.Columns.Add("v", typeof(decimal));
        table.Rows.Add(7m);
        using var rows = table.CreateDataReader();
        using var reader = NamedType.Over(rows, name);
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal(expected, df.Schema["v"].ToString());
        Assert.Equal(7m, df["v"].GetValue<decimal>(0));
    }

    [Fact]
    public void Undeclared_IsDecimal38_18()
    {
        var table = new DataTable();
        table.Columns.Add("v", typeof(decimal));
        table.Rows.Add(1.2500m);
        using var reader = table.CreateDataReader();
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal("decimal[38,18]", df.Schema["v"].ToString());
        Assert.Equal(1.25m, df["v"].GetValue<decimal>(0));
    }

    [Fact]
    public void AValueThatDoesNotFit_IsRefused_NamingItsColumn()
    {
        var table = new DataTable();
        table.Columns.Add("v", typeof(decimal));
        table.Rows.Add(123456789012345678901m); // 21 integer digits, and 18 of fraction kept
        using var reader = table.CreateDataReader();
        var refusal = Assert.ThrowsAny<Exception>(() => DataFrame.ReadDatabase(reader));
        Assert.Contains("Column 'v'", refusal.Message);
        Assert.Contains("does not fit decimal(38, 18)", refusal.Message);
    }
}
