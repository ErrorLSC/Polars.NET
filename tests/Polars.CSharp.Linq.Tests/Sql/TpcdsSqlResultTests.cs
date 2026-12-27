#nullable enable
using System.Globalization;
using DuckDB.NET.Data;
using Kaminari.Samidare.Config;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Kaminari.Samidare.Sql;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Linq.Backend;
using Polars.Tpcds.Tests;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// DuckDB's 99 TPC-DS texts run through the SQL frontend on Polars give DuckDB's rows (sql-frontend S6), compared in
/// order: integers, decimals, strings and dates exactly, floating values within 1e-9 relative. Where DuckDB gives a double
/// and the frontend a decimal (decimal division and AVG stay decimals here, Q4), within one unit of the decimal's last
/// digit. NULL only matches NULL. DuckDB runs with LINQ's NULL order, the frontend's default (Q3).
/// </summary>
[Trait("Category", "Sql")]
public class TpcdsSqlResultTests
{
    static readonly Lazy<ISqlCatalog> Catalog = new(() =>
    {
        var catalog = new SqlCatalog();
        foreach (var path in Directory.GetFiles(TpcdsData.DataDir, "*.parquet"))
            catalog.Register(Path.GetFileNameWithoutExtension(path), PolarsTableSources.OfLazyFrame(LazyFrame.ScanParquet(path).Handle));
        return catalog;
    });

    [Theory]
    [MemberData(nameof(TpcdsSqlParseTests.Queries), MemberType = typeof(TpcdsSqlParseTests))]
    public void Query_gives_DuckDBs_rows(int n)
    {
        var text = TpcdsSqlParseTests.Text(n);
        var expected = SqlOracle.DuckDbRows(TpcdsData.DataDir, text);
        var actual = Run(Catalog.Value, text);
        var difference = SqlOracle.Difference(expected, actual);
        if (difference is not null)
        {
            var unordered = SqlOracle.Difference(SqlOracle.Sorted(expected), SqlOracle.Sorted(actual)) is null ? " (the same rows in another order)" : "";
            Assert.Fail($"Q{n}: {difference}{unordered}; {expected.Count} rows expected, {actual.Count} given");
        }
    }

    /// The query through the SQL frontend, optimized and run as the LINQ provider runs its plans.
    internal static List<object?[]> Run(ISqlCatalog catalog, string text)
    {
        using var df = new DataFrame(PolarsWrapper.LazyCollect(PolarsSql.LazyFrame(catalog, text), PlEngine.Auto));
        var width = df.ColumnNames.Length;
        var rows = new List<object?[]>((int)df.Height);
        for (var r = 0; r < df.Height; r++)
        {
            var row = new object?[width];
            for (var c = 0; c < width; c++) row[c] = Value(df.Column(c), r);
            rows.Add(row);
        }
        return rows;

        // A struct: the values of its fields, in order.
        static object? Value(Series series, int row)
        {
            if (series.DataType.Kind != DataTypeKind.Struct || series.IsNullAt(row)) return series[row];
            using var fields = series.Unnest();
            return Enumerable.Range(0, fields.ColumnNames.Length).Select(c => Value(fields.Column(c), row)).ToArray();
        }
    }
}
