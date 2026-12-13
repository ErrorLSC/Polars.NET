using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests;

/// <summary>
/// A DistinctBy key compares what its parts compute: the members they are assigned to may be named like other columns.
/// </summary>
public class LinqDistinctByKeyTests
{
    private record Sale(int Id, int Year, int Month, double Price);
    private record Period(int Year, int Month);
    private class Slot { public int Year { get; set; } public int Month { get; set; } }

    private static DataFrame Sales() => DataFrame.From<Sale>([new(1, 2024, 1, 1.2), new(2, 2025, 1, 1.7), new(3, 2025, 2, 2.5), new(4, 2025, 2, 2.5)]);

    private static int[] Ids(IQueryable<Sale> query) => [.. query.OrderBy(s => s.Id).Select(s => s.Id)];

    [Fact]
    public void A_key_of_columns_runs_in_the_engine_under_any_names()
    {
        using var df = Sales();
        var sales = df.AsQueryable<Sale>();

        Assert.Equal([1, 2, 3], Ids(sales.DistinctBy(s => new { s.Year, s.Month })));
        Assert.Equal([1, 2], Ids(sales.DistinctBy(s => new { Y = s.Year })));
        Assert.Equal([1, 3], Ids(sales.DistinctBy(s => new { Year = s.Month })));
        Assert.Equal([1, 3], Ids(sales.DistinctBy(s => new Period(s.Month, s.Month))));
        Assert.Equal([1, 2], Ids(sales.DistinctBy(s => (long)s.Year)));
        Assert.Equal([1, 2], Ids(sales.DistinctBy(s => (double?)s.Year)));
        Assert.Equal([1, 2], Ids(sales.DistinctBy(s => (object)s.Year)));
        Assert.Equal([1, 2, 3], Ids(sales.DistinctBy(s => new Slot { Year = s.Month, Month = s.Year })));
    }

    [Fact]
    public void A_key_with_a_computed_part_is_not_taken_for_columns()
    {
        using var df = Sales();
        var sales = df.AsQueryable<Sale>();

        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => new { Year = s.Year / 10 })));
        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => new Period(s.Year / 10, s.Month))));
        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => new Slot { Year = s.Year / 10 })));
        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => new DateOnly(s.Year, 1, 1))));
        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => (int)s.Price)));
        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => new { Price = (int)s.Price })));
        Assert.Throws<PolarsPushdownException>(() => Ids(sales.DistinctBy(s => (byte)s.Year)));
    }

    /// <summary>The way to a computed key: compute it first.</summary>
    [Fact]
    public void A_computed_key_may_be_projected_first()
    {
        using var df = Sales();

        int[] ids = [.. df.AsQueryable<Sale>().Select(s => new { s.Id, NewYear = new DateOnly(s.Year, 1, 1) }).DistinctBy(s => s.NewYear).OrderBy(s => s.Id).Select(s => s.Id)];

        Assert.Equal([1, 2], ids);
    }
}
