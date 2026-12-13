using Kaminari.Samidare.Sql;
using Polars.CSharp;
using Polars.NET.Core.Linq.Backend;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>Aggregates of a constant, through the SQL frontend: one value per row of the group, the partition or the table.</summary>
[Trait("Category", "Sql")]
public class SqlConstantAggregateTests
{
    private record Row(int k, int n);

    [Theory]
    [InlineData("select k, count(4), count(null), sum(4), avg(4), min(4) from t group by k order by k", "0,4,0,16,4,4;1,3,0,12,4,4")]
    [InlineData("select count(4), sum(4) from t", "7,28")]
    [InlineData("select count(4), sum(4), min(4) from t where n > 99", "0,,")]
    [InlineData("select k from t group by k having sum(4) > 12", "0")]
    [InlineData("select n, sum(4) over (partition by k), count(4) over (partition by k) from t where n < 3 order by n", "0,8,2;1,4,1;2,8,2")]
    [InlineData("select n, sum(4) over (order by n), count(4) over (order by n) from t where n < 3 order by n", "0,4,1;1,8,2;2,12,3")]
    [InlineData("select n, sum(4) over (order by n rows between 1 preceding and current row) from t where n < 3 order by n", "0,4;1,8;2,8")]
    public void A_constant_has_a_value_per_row(string text, string expected)
    {
        using var frame = DataFrame.From<Row>([.. Enumerable.Range(0, 7).Select(i => new Row(i % 2, i))]);
        using var lazy = frame.Lazy();
        var catalog = new SqlCatalog();
        catalog.Register("t", PolarsTableSources.OfLazyFrame(lazy.Handle));
        var rows = TpcdsSqlResultTests.Run(catalog, text);
        Assert.Equal(expected, string.Join(";", rows.Select(row => string.Join(",", row))));
    }
}
