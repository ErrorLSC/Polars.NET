using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record GeRow(string Key, int Day, double Value, DateOnly Date);
public record GeElement(double V);

/// <summary>
/// GroupBy with an element selector whose members are computed: the aggregates read the computed values. They were looked
/// up by name instead: not found, or (<c>new { Value = r.Value * 2 }</c>) silently the source's own column.
/// </summary>
public class LinqGroupElementSelectorTests
{
    private static readonly GeRow[] Rows =
    [
        new("a", 1, 1, new(2025, 3, 1)), new("a", 2, 3, new(2026, 3, 1)),
        new("b", 2, 5, new(2026, 4, 1)), new("b", 3, 7, new(2024, 4, 1)),
    ];

    private static void AssertNative<T>(Func<IQueryable<GeRow>, IQueryable<T>> query)
    {
        using var df = DataFrame.FromRows(Rows);
        var native = query(df.AsQueryable<GeRow>());
        Assert.Contains("100% Native Pushdown", native.Explain());
        Assert.Equal(query(Rows.AsQueryable()).AsEnumerable().Select(x => x!.ToString()).Order(), native.AsEnumerable().Select(x => x!.ToString()).Order());
    }

    [Fact]
    public void A_Computed_Member_Named_As_A_Source_Column_Is_Not_That_Column()
    {
        AssertNative(q => q.GroupBy(r => r.Key, r => new { Value = r.Value * 2 }).Select(g => new { g.Key, S = g.Sum(x => x.Value) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { Day = r.Day + 1, r.Value }).Select(g => new { g.Key, S = g.Where(x => x.Day > 2).Sum(x => x.Value) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { Value = r.Day, Day = r.Value }).Select(g => new { g.Key, S = g.Sum(x => x.Value), D = g.Max(x => x.Day) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { Key = r.Day * 10 }).Select(g => new { g.Key, S = g.Sum(x => x.Key) }));
    }

    [Fact]
    public void Aggregates_Read_Computed_Members()
    {
        AssertNative(q => q.GroupBy(r => r.Key, r => new { V = r.Value * 2 })
            .Select(g => new { g.Key, S = g.Sum(x => x.V + 1), M = g.Max(x => x.V), A = g.Average(x => x.V), N = g.Count(x => x.V > 2), C = g.Count() }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { r.Date.Year, Late = r.Day > 1 }).Select(g => new { g.Key, Y = g.Max(x => x.Year), N = g.Count(x => x.Late) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new GeElement(r.Value * 2)).Select(g => new { g.Key, S = g.Sum(x => x.V) }));
        AssertNative(q => q.GroupBy(r => r.Day % 2, r => new { V = r.Value * 2, One = 1L }).Select(g => new { g.Key, S = g.Sum(x => x.V), N = g.Sum(x => x.One) }));
    }

    [Fact]
    public void Having_And_Result_Selectors_Read_Computed_Members()
    {
        AssertNative(q => q.GroupBy(r => r.Key, r => new { V = r.Value * 2 }).Where(g => g.Sum(x => x.V) > 8).Select(g => new { g.Key, S = g.Sum(x => x.V) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { V = r.Value * 2 }, (k, g) => new { K = k, S = g.Sum(x => x.V) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { Value = r.Value * 2 }, (k, g) => new { K = k, S = g.Sum(x => x.Value) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => new { Value = r.Day }, (k, g) => new { K = k, S = g.Sum(x => x.Value), N = g.Count() }));
        AssertNative(q => q.GroupBy(r => new { r.Key, r.Day }, r => r.Value * 2, (k, g) => new { k.Key, k.Day, S = g.Sum() }));
    }
}
