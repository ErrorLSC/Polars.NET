using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record SkRow(int Id, char C, char? Cn, double D, DateTime T, DateTime? Tn, TimeSpan? S, DateOnly? O);

public record SkOther(int Id, int Month);

/// <summary>Values whose type in the engine is not .NET's: parts of dates (8 or 16 bits), characters (text), groups in a join.</summary>
public class LinqScalarKindTests
{
    private static readonly SkRow[] Rows =
    [
        new(1, 'a', 'a', 2.5, new(2024, 2, 29, 13, 45, 50), new(2024, 1, 2), TimeSpan.FromHours(1), DateOnly.MinValue),
        new(2, '5', null, -2.5, new(2023, 12, 31, 23, 59, 59), null, null, null),
        new(3, 'é', 'z', 3.2, new(1990, 7, 4), new(1990, 7, 4), null, null),
        new(4, 'a', '5', 0, new(2024, 11, 28, 5, 0, 1), null, null, null),
    ];

    private static readonly SkOther[] Others = [new(1, 2), new(2, 7), new(3, 5)];

    private static void AssertSame<T>(Func<IQueryable<SkRow>, IQueryable<SkOther>, IQueryable<T>> query)
    {
        using var rows = DataFrame.From<SkRow>(Rows);
        using var others = DataFrame.From<SkOther>(Others);
        Assert.Equal([.. query(Rows.AsQueryable(), Others.AsQueryable())], query(rows.AsQueryable<SkRow>(), others.AsQueryable<SkOther>()).ToList());
    }

    [Fact]
    public void Parts_Of_A_Date_Are_Ints()
    {
        AssertSame((q, _) => q.Select(x => x.T.Year * 10000 + x.T.Month * 100 + x.T.Day));
        AssertSame((q, _) => q.Select(x => x.T.Hour * 60 + x.T.Minute));
        AssertSame((q, _) => q.Select(x => new { D = x.T.DayOfYear * 1000, S = x.T.Second * 100 }));
        AssertSame((q, _) => q.Where(x => x.T.Month * 100 + x.T.Day > 300).OrderBy(x => x.T.Month * 100).Select(x => x.Id));
        AssertSame((q, _) => q.GroupBy(x => (x.T.Month - 1) / 3 + 1).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => x.T.Month).Select(g => g.Key * 100 + g.Count()));
    }

    [Fact]
    public void Characters_Compare_As_Characters()
    {
        AssertSame((q, _) => q.Where(x => x.C == 'a').Select(x => x.Id));
        AssertSame((q, _) => q.Where(x => x.C != 'a' && 'b' > x.C).Select(x => x.Id));
        AssertSame((q, _) => q.Where(x => x.C >= '0' && x.C <= '9').Select(x => x.Id));
        AssertSame((q, _) => q.Where(x => x.Cn == x.C).Select(x => x.Id));
        AssertSame((q, _) => q.Where(x => x.Cn == null || x.Cn != 'a').Select(x => x.Id));
        AssertSame((q, _) => q.GroupBy(x => x.C == 'a').Select(g => new { g.Key, N = g.Count(x => x.C > 'a') }));
        AssertSame((q, _) => q.Select(x => new { Code = (int)x.C, Digit = x.C - '0', Letter = (char)(x.Id + 64) }));
    }

    [Fact]
    public void Groups_Of_Another_Query_Are_Refused()
    {
        AssertSame((q, r) => from g in q.GroupBy(x => x.T.Month) join y in r on g.Key equals y.Month select new { y.Id, g.Key });
        AssertSame((q, r) => from y in r join g in q.GroupBy(x => x.T.Month).Select(g => new { g.Key, N = g.Count() }) on y.Month equals g.Key select new { y.Id, g.Key, g.N });
        using var rows = DataFrame.From<SkRow>(Rows);
        using var others = DataFrame.From<SkOther>(Others);
        var (q, r) = (rows.AsQueryable<SkRow>(), others.AsQueryable<SkOther>());
        var refusal = Assert.ThrowsAny<Exception>(() => (from y in r join g in q.GroupBy(x => x.T.Month) on y.Month equals g.Key select new { y.Id, g.Key }).ToList());
        Assert.Contains("Select what it reads of them first", refusal.Message);
    }

    [Fact]
    public void Rounding_Down_Or_Up_And_HasValue_Of_Times()
    {
        AssertSame((q, _) => q.Select(x => Math.Round(x.D, MidpointRounding.ToNegativeInfinity)));
        AssertSame((q, _) => q.Select(x => Math.Round(x.D, MidpointRounding.ToPositiveInfinity)));
        AssertSame((q, _) => q.Where(x => x.Tn.HasValue && x.Tn.Value.Year == 2024).Select(x => x.Id));
        AssertSame((q, _) => q.Where(x => !x.S.HasValue || x.O.HasValue).Select(x => x.Id));
        AssertSame((q, _) => q.GroupBy(x => x.Tn.HasValue).Select(g => new { g.Key, N = g.Count() }));
    }
}
