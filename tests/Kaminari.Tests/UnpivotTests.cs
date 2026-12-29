using Kaminari.Inazuma;
using Kaminari.Linq;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Rows made of a row's columns where blocks end in the middle of a row: filtered before, limited behind, with constants, nulls and lists among the cells.</summary>
public sealed class UnpivotTests
{
    [Theory]
    [InlineData(64, 1)]
    [InlineData(64, 4)]
    [InlineData(2048, 4)]
    public void TheRows_AreLinqToObjects_WhereverABlockEnds(int blockRows, int threads)
    {
        Query<Order> orders = Rows.Orders.AsQuery(new EngineOptions(BlockRows: blockRows, Threads: threads), 100);
        Query<Basket> baskets = Rows.Baskets.AsQuery(new EngineOptions(BlockRows: blockRows, Threads: threads), 100);
        Same(static o => o.Where(static x => x.Id % 3 != 1).SelectMany(static x => new[]
        {
            new { x.Id, x.Region, Kind = "item", Text = x.Item, Value = (decimal?)x.Amount, Flag = x.Paid },
            new { x.Id, x.Region, Kind = "a text no view holds in place", Text = (string?)"a text of many letters", Value = (decimal?)null, Flag = true },
            new { x.Id, x.Region, Kind = "region", Text = (string?)(x.Region + " of many letters " + x.Id), Value = (decimal?)(x.Amount * 0.5m), Flag = !x.Paid },
        }));
        Same(static o => o.SelectMany(static x => new[] { x.Units, null, x.Quantity }).Where(static v => v != 3).Skip(7).Take(333));
        Func<IQueryable<Basket>, IQueryable> lists = static b => b.Where(static x => x.Id % 2 == 0).SelectMany(static x => new[] { new { x.Id, x.Names, Of = x.Scores }, new { x.Id, x.Names, Of = (double?[]?)null } });
        Assert.Equal(ShapeText.Of(lists(Rows.Baskets.AsQueryable()), true), ShapeText.Of(lists(baskets), true));

        void Same(Func<IQueryable<Order>, IQueryable> query) => Assert.Equal(ShapeText.Of(query(Rows.Orders.AsQueryable()), true), ShapeText.Of(query(orders), true));
    }

    public sealed record Named(string Text, int Id);

    [Fact]
    public void ACellThatFails_FailsTheQuery_AndAFilterOnTheRowsOwnColumns_LeavesItsRowOut()
    {
        SqlCatalog catalog = new();
        catalog.Add("t", ((Named[])[new("1", 1), new("x", 2)]).AsQuery());
        const string Sql = "SELECT v FROM t UNPIVOT (v FOR n IN (Text::INTEGER AS 'a', 5 AS 'b'))";
        Assert.Contains("'x'", Assert.Throws<InvalidCastException>(() => catalog.Query(Sql).ToList<int>()).Message);
        Assert.Equal([1, 5], catalog.Query($"{Sql} WHERE Id = 1").ToList<int>());
    }
}
