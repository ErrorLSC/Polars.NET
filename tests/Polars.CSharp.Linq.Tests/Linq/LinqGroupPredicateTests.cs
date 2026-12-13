using Kaminari.Samidare;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record GpRow(string Key, int Day, double? Value);

/// <summary>
/// Conditions on groups: <c>g.Any(..)</c> as an aggregate of the engine (it was a managed callback per group), and
/// steps that name the group differently (<c>Where(g => ..).Select(x => ..)</c>, which ran in memory).
/// </summary>
public class LinqGroupPredicateTests
{
    private static readonly GpRow[] Rows =
    [
        new("a", 1, 1), new("a", 3, 5), new("b", 2, null), new("b", 1, 4), new("c", 0, 7), new("d", 5, null),
    ];

    private static void AssertNative<T>(Func<IQueryable<GpRow>, IQueryable<T>> query)
    {
        using var df = DataFrame.FromRows(Rows);
        var native = query(df.AsQueryable<GpRow>());
        var report = ((IQueryExplainable)native).InspectPlan(true);
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport());
        Assert.Equal(query(Rows.AsQueryable()).AsEnumerable().Select(x => x!.ToString()), native.AsEnumerable().Select(x => x!.ToString()));
    }

    [Fact]
    public void Any_Is_An_Aggregate()
    {
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => g.Any(r => r.Day >= 2)).Select(g => new { g.Key, N = g.Count() }));
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => !g.Any(r => r.Day >= 2)).Select(g => new { g.Key, N = g.Count() }));
        AssertNative(q => q.GroupBy(r => r.Key).Select(g => new { g.Key, All = g.Any(), Late = g.Any(r => r.Day > 1), Both = g.Where(r => r.Day > 0).Any(r => r.Day < 2) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => r.Day).Select(g => new { g.Key, All = g.Any(), Late = g.Any(d => d > 1), Distinct = g.Distinct().Any() }));
    }

    [Fact]
    public void Any_Over_Nulls_Counts_Rows_Not_Values()
    {
        AssertNative(q => q.GroupBy(r => r.Key).Select(g => new { g.Key, Big = g.Any(r => r.Value > 3), Missing = g.Any(r => r.Value == null) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => r.Value).Select(g => new { g.Key, All = g.Any(), Values = g.Select(v => v).Any() }));
    }

    [Fact]
    public void All_Is_An_Aggregate()
    {
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => g.All(r => r.Day >= 2)).Select(g => new { g.Key, N = g.Count() }));
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => !g.All(r => r.Day >= 2)).Select(g => new { g.Key, N = g.Count() }));
        // No rows pass the filter: true. A null value passes no comparison.
        AssertNative(q => q.GroupBy(r => r.Key).Select(g => new { g.Key, Late = g.Where(r => r.Day > 2).All(r => r.Day > 4), Big = g.All(r => r.Value > 3), Missing = g.All(r => r.Value == null) }));
        AssertNative(q => q.GroupBy(r => r.Key).Select(g => new { g.Key, Not = g.All(r => !(r.Value > 3)), Of = g.Where(r => r.Value > 3).All(r => r.Day > 0) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => r.Day).Select(g => new { g.Key, Late = g.All(d => d > 1), Distinct = g.Distinct().All(d => d > 0) }));
    }

    [Fact]
    public void Steps_May_Name_The_Group_Differently()
    {
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => g.Count(r => r.Day >= 1) > 0).Select(x => new { x.Key, M = x.Max(r => r.Day) }));
        AssertNative(q => q.GroupBy(r => r.Key).Where(a => a.Count() > 1).Where(b => b.Key != "z").OrderByDescending(c => c.Sum(r => r.Day)).Select(d => new { d.Key, S = d.Sum(r => r.Day) }));
        AssertNative(q => q.GroupBy(r => r.Key, r => r.Day).Where(g => g.Sum() > 1).Select(x => new { x.Key, S = x.Sum() }));
        // An element named as the group of another step.
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => g.Count() > 1).OrderByDescending(x => x.Sum(g => g.Day)).Select(y => y.Sum(g => g.Day)));
        // A second grouping keeps its own name.
        AssertNative(q => q.GroupBy(r => r.Key).Where(g => g.Count() > 0).Select(x => new { x.Key, N = x.Count() })
            .GroupBy(r => r.N).Where(g => g.Any(r => r.Key != "c")).Select(y => new { y.Key, C = y.Count() }));
    }
}
