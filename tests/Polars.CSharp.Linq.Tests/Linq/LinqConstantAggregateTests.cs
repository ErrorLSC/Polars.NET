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

    [Fact]
    public void The_key_is_read_inside_a_lambda_over_the_rows()
    {
        Check(s => s.GroupBy(r => r.K).Select(g => new { g.Key, Sum = g.Sum(r => r.N * g.Key), Keys = g.Sum(r => g.Key + 1) }));
        Check(s => s.GroupBy(r => r.K).Select(g => new { g.Key, Sum = g.Sum(r => r.Key + g.Key) }));
        Check(s => s.GroupBy(r => r.N % 3).Select(g => new { g.Key, Sum = g.Sum(r => r.N * g.Key) }));
        Check(s => s.GroupBy(r => new { r.K, Third = r.N % 3 }).Select(g => new { g.Key.K, g.Key.Third, Sum = g.Sum(r => r.N + g.Key.Third * 10 + g.Key.K) }));
        Check(s => s.GroupBy(r => new { r.K }).Select(g => new { g.Key.K, Sum = g.Sum(r => r.N + g.Key.K) }));
    }

    [Fact]
    public void The_key_parameter_is_read_inside_a_lambda_over_the_rows()
    {
        Check(s => s.GroupBy(r => r.K, (k, g) => new { k, Sum = g.Sum(r => r.N * k) }));
        Check(s => s.GroupBy(r => r.N % 3, r => r.N, (k, g) => new { k, Sum = g.Sum(n => n + k) }));
        // The row's parameter has the key selector's name.
        Check(s => s.GroupBy(x => x.K, (k, g) => new { k, Sum = g.Sum(x => x.N + k) }));
    }
}
