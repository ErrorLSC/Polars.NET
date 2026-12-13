using Kaminari.Samidare;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// Conditions over captured values alone: the branch or the operand they leave out is never evaluated, as in .NET, and
/// does not keep the query out of the engine.
/// </summary>
public class LinqCapturedConditionTests
{
    private record Row(int N, double X);

    private record Range(int Min, double Scale);

    private static readonly Row[] Rows = [.. Enumerable.Range(0, 10).Select(i => new Row(i, i * 0.5))];

    private static void Check<T>(Func<IQueryable<Row>, IQueryable<T>> query)
    {
        using var frame = DataFrame.FromRows(Rows);
        var native = query(frame.AsQueryable(Rows));
        var report = ((IQueryExplainable)native).InspectPlan(true);
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport());
        Assert.Equal([.. query(Rows.AsQueryable())], native.ToList());
    }

    [Fact]
    public void The_branch_left_out_is_not_evaluated()
    {
        foreach (var range in (Range[])[null, new(3, 2.0), null, new(7, 4.0)])
        {
            Check(s => s.Where(r => range == null ? r.N < 2 : r.N > range.Min).Select(r => r.N));
            Check(s => s.Select(r => range != null ? r.X * range.Scale : r.X));
            Check(s => s.GroupBy(r => r.N % 2).Select(g => new { g.Key, Sum = g.Sum(r => range != null ? r.X * range.Scale : r.X) }));
        }
    }

    [Fact]
    public void The_operand_left_out_is_not_evaluated()
    {
        foreach (var range in (Range[])[null, new(3, 2.0), null, new(7, 4.0)])
        {
            Check(s => s.Where(r => range == null || r.N > range.Min).Select(r => r.N));
            Check(s => s.Where(r => range != null && r.N > range.Min).Select(r => r.N));
            Check(s => s.Where(r => r.N > 1 && (range == null || r.N > range.Min)).Select(r => r.N));
        }
        foreach (var least in (int?[])[null, 4, 8])
            Check(s => s.Where(r => !least.HasValue || r.N > least.Value).Select(r => r.N));
    }

    [Fact]
    public void Whole_query_reductions_too()
    {
        using var frame = DataFrame.FromRows(Rows);
        foreach (var range in (Range[])[null, new(3, 2.0)])
        {
            Assert.Equal(Rows.Count(r => range == null || r.N > range.Min), frame.AsQueryable(Rows).Count(r => range == null || r.N > range.Min));
            Assert.Equal(Rows.Sum(r => range == null ? r.X : r.X * range.Scale), frame.AsQueryable(Rows).Sum(r => range == null ? r.X : r.X * range.Scale));
        }
    }
}
