using Polars.CSharp;
using Polars.CSharp.Linq;
using Pl = Polars.CSharp.Polars;

namespace Polars.Config.Tests;

/// <summary>
/// LINQ's cardinality checks (First, Single, ElementAt of a correlated subquery or of a group) run as a native check in
/// the engine, so they throw the exception LINQ to Objects throws with managed callbacks disallowed too.
/// </summary>
public class LinqCountCheckTests
{
    public record Sale(int Id, int K, int V);
    public record Shop(int Id, string Name);

    private static readonly Sale[] Sales = [new(1, 1, 5), new(2, 2, 3), new(3, 1, 7), new(4, 3, 1)];
    private static readonly Shop[] Unique = [new(1, "one"), new(2, "two"), new(3, "three")];
    private static readonly Shop[] Missing = [new(1, "one"), new(2, "two")];
    private static readonly Shop[] Twice = [new(1, "one"), new(2, "two"), new(3, "three"), new(3, "drei")];

    /// <summary>The query's result as text, or the type of the exception it fails with.</summary>
    private static string Outcome(Func<IQueryable<Sale>, IQueryable<Shop>, object> query, IQueryable<Sale> sales, IQueryable<Shop> shops)
    {
        try { return string.Join(",", ((System.Collections.IEnumerable)query(sales, shops)).Cast<object>()); }
        catch (Exception e) when (e is InvalidOperationException or ArgumentOutOfRangeException) { return e.GetType().Name; }
    }

    private static void Same(Shop[] shops, Func<IQueryable<Sale>, IQueryable<Shop>, object> query)
    {
        string expected = Outcome(query, Sales.AsQueryable(), shops.AsQueryable());
        using var sales = DataFrame.From(Sales);
        using var shopFrame = DataFrame.From(shops);
        foreach (bool disallow in (bool[])[false, true])
        {
            using var _ = Pl.Config.SetDisallowUdfPushdown(disallow).BeginScope();
            Assert.Equal(expected, Outcome(query, sales.AsQueryable<Sale>(), shopFrame.AsQueryable<Shop>()));
        }
    }

    [Fact]
    public void Correlated_Single_And_First_Throw_As_Linq_Does()
    {
        foreach (var shops in (Shop[][])[Unique, Missing, Twice])
        {
            Same(shops, (q, y) => q.Select(x => y.Single(s => s.Id == x.K).Name).ToList());
            Same(shops, (q, y) => q.Select(x => y.First(s => s.Id == x.K).Name).ToList());
            Same(shops, (q, y) => q.Select(x => y.Where(s => s.Id == x.K).Select(s => s.Name).SingleOrDefault()).ToList());
        }
    }

    [Fact]
    public void Group_First_And_ElementAt_Throw_As_Linq_Does()
    {
        Same(Unique, (q, y) => q.GroupBy(x => x.K).Select(g => g.First(x => x.V > 4).Id).ToList());
        Same(Unique, (q, y) => q.GroupBy(x => x.K).Select(g => g.OrderBy(x => x.Id).ElementAt(1).Id).ToList());
        Same(Unique, (q, y) => q.GroupBy(x => x.K).Where(g => g.Count() > 1).Select(g => g.OrderBy(x => x.Id).ElementAt(1).Id).ToList());
    }
}
