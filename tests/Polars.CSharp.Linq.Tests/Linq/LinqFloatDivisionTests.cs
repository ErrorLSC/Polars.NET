using Kaminari.Samidare;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// Floating values divided by a constant: the quotient .NET gives, where the engine multiplies by the reciprocal.
/// </summary>
public class LinqFloatDivisionTests
{
    private record Row(int K, double X, float S, double? O);

    private static readonly Row[] Rows =
    [
        .. Enumerable.Range(0, 3000).Select(i => new Row(i % 7, i, i * 0.5f, i % 5 == 0 ? null : i * 0.1)),
        new(0, double.NaN, float.NaN, double.NaN), new(1, double.PositiveInfinity, float.NegativeInfinity, -0.0), new(2, -0.0, -0f, double.Epsilon),
    ];

    public static TheoryData<double> Divisors =>
        [10.0, 49.0, 0.1, -7.3, 1e-310, 2.0, 0.25, 0.0, -0.0, double.PositiveInfinity, double.NaN, double.Epsilon, double.MaxValue, Math.ScaleB(1, 1023)];

    private static void Check<T>(Func<IQueryable<Row>, IQueryable<T>> query)
    {
        using var frame = DataFrame.FromRows(Rows);
        var native = query(frame.AsQueryable(Rows));
        var report = ((IQueryExplainable)native).InspectPlan(true);
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport());
        Assert.Equal([.. query(Rows.AsQueryable())], native.ToList());
    }

    [Theory]
    [MemberData(nameof(Divisors))]
    public void Values_are_dotnets(double c)
    {
        float s = (float)c;
        Check(q => q.Select(r => r.X / c));
        Check(q => q.Select(r => r.S / s));
        Check(q => q.Select(r => r.O / c));
        Check(q => q.Where(r => r.X / c >= 1.0).Select(r => r.X));
        Check(q => q.GroupBy(r => r.K).Select(g => new { g.Key, Max = g.Where(r => r.X < 3000).Max(r => r.X / c), Of = g.Count() / c }));
    }

    [Fact]
    public void A_whole_quotient_stays_whole()
    {
        Check(q => q.Where(r => r.X < 3000).Select(r => Math.Floor(r.X / 49.0)));
        Check(q => q.Where(r => r.X < 3000).GroupBy(r => (int)(r.X / 49.0)).Select(g => new { g.Key, N = g.Count() }));
    }

    [Fact]
    public void A_power_of_two_stays_the_engines_division()
    {
        using var frame = DataFrame.FromRows(Rows);
        Assert.DoesNotContain("dotnet", frame.AsQueryable(Rows).Select(r => r.X / 4.0).Explain().ToLowerInvariant());
    }
}
