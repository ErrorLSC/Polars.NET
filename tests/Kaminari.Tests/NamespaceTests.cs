using System.Reflection;
using Kaminari;
using Kaminari.Sql;

namespace Outside.Of;

/// <summary>What code in a namespace of its own opens: <c>Kaminari</c> for a query, <c>Kaminari.Sql</c> beside it for SQL, and never <c>Kaminari.Linq</c>.</summary>
public sealed class NamespaceTests
{
    public sealed record Sale(int Id, string Shop, int Amount);

    private static readonly Sale[] Sales = [new(1, "a", 3), new(2, "b", 5), new(3, "a", 7)];

    [Fact]
    public void RowsInMemory_AreQueried_InLinqAndInSql_WithoutKaminariLinq()
    {
        Query<Sale> sales = Query.ScanRows(Sales);
        Assert.Equal([1, 3], sales.Where(static s => s.Shop == "a").Select(static s => s.Id).ToList());

        SqlCatalog catalog = new();
        catalog.Add("sales", sales);
        catalog.Add("ids", Query.ScanRows([2, 3]));
        Query totals = catalog.Query("SELECT shop, sum(amount) FROM sales WHERE id IN (SELECT value FROM ids) GROUP BY shop ORDER BY shop");
        Assert.Equal([("a", 7), ("b", 5)], totals.ToList<(string, int)>());
    }

    [Fact]
    public void AnOrderSaid_IsBelieved_AndNotOfAQuery()
    {
        Sale[] turned = [.. Sales.Reverse()];
        Assert.Equal(turned, Query.ScanRows(turned, sortedBy: static rows => rows.OrderBy(static s => s.Id)).OrderBy(static s => s.Id).ToList());
        Assert.Throws<ArgumentException>(static () => Query.ScanRows(Query.ScanRows(Sales), sortedBy: static rows => rows.OrderBy(static s => s.Id)));
        Assert.Throws<ArgumentNullException>(static () => Query.ScanRows((IEnumerable<Sale>)null!));
    }

    /// <summary>A path where rows are asked for is told by the compiler, of overloads that are errors to call; characters are rows where they are named.</summary>
    [Fact]
    public void AText_IsNoRows_ButForItsCharacters()
    {
        Assert.Equal(2, Query.ScanRows<char>("path").Count(static c => c > 'h'));
        MethodInfo[] refused =
        [
            typeof(Query).GetMethod(nameof(Query.ScanRows), [typeof(string), typeof(string)])!,
            typeof(SqlCatalog).GetMethod(nameof(SqlCatalog.Add), [typeof(string), typeof(string)])!,
            typeof(Kaminari.Linq.QueryExtensions).GetMethod("AsQuery", [typeof(string)])!,
        ];
        Assert.All(refused, static method =>
        {
            ObsoleteAttribute told = method.GetCustomAttribute<ObsoleteAttribute>()!;
            Assert.True(told.IsError);
            Assert.Contains("Query.ScanParquet(path)", told.Message);
        });
    }
}
