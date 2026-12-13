using Kaminari.Samidare;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// Aggregates over a selector or a predicate that reads no column, or the group's key: it has a value for every row of
/// the group, as in LINQ to Objects.
/// </summary>
public class LinqConstantAggregateTests
{
    /// <summary>Key is a column here, which a group's Key must not be taken for, nor the other way around.</summary>
    private record Row(int K, int N, int Key);

    private static readonly Row[] Rows = [.. Enumerable.Range(0, 7).Select(i => new Row(i % 2, i, i * 10))];

    private static void Check<T>(Func<IQueryable<Row>, IQueryable<T>> query)
    {
        using var frame = DataFrame.FromRows(Rows);
        var native = query(frame.AsQueryable(Rows));
        var report = ((IQueryExplainable)native).InspectPlan(true);
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport());
        Assert.Equal([.. query(Rows.AsQueryable())], native.ToList());
    }

    [Fact]
    public void A_constant_is_aggregated_once_per_row()
    {
        int three = 3;
        bool yes = true;
        Check(s => s.GroupBy(r => r.K).Select(g => new { g.Key, Sum = g.Sum(r => three), Count = g.Count(r => yes), Long = g.Sum(r => 4L) }));
        Check(s => s.GroupBy(r => r.K, (k, g) => new { k, Sum = g.Sum(r => 1.5) }));
    }
}
