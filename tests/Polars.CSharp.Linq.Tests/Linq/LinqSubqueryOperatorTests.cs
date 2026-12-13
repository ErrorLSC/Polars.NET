using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests;

/// <summary>
/// Subqueries that order, limit, group, join or combine rows chosen by the row around them: each runs in the engine for all
/// the outer rows at once and gives the rows LINQ to Objects does, or its exception.
/// </summary>
public class LinqSubqueryOperatorTests
{
    private record Found(int A, double? V);

    private static readonly ClashRow[] Rows =
    [
        new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(1, 1, 2), new(2, 3, 2), new(1, 2, 3), new(4, 1, 5), new(5, 4, 4), new(2, 5, 1), new(4, 5, 2), new(3, 2, 7), new(6, 6, 3),
    ];

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>>> Filters = new()
    {
        ["the first one"] = q => q.Where(x => q.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).Any(y => y.A == x.B)),
        ["the first three of a range"] = q => q.Where(x => q.Where(y => y.B >= x.A).OrderByDescending(y => y.C).ThenBy(y => y.A).Take(3).All(y => y.A != x.B)),
        ["First in a condition"] = q => q.Where(x => q.Any(y => y.B == x.A + 1) && q.First(y => y.B == x.A + 1).C > 1),
        ["First two levels in"] = q => q.Where(x => q.Any(y => y.A == x.A && q.Where(z => z.A == y.A && z.B >= x.B).OrderBy(z => z.C).First().B == x.B)),
        ["no first one"] = q => q.Where(x => q.Where(y => y.B == x.A + 1).FirstOrDefault() == null),
        ["a first one"] = q => q.Where(x => q.FirstOrDefault(y => y.B == x.A + 1) != null),
        ["Any group"] = q => q.Where(x => q.Where(y => y.B >= x.A).GroupBy(y => y.C).Any(g => g.Count() > x.B)),
        ["All groups"] = q => q.Where(x => q.Where(y => y.B == x.A).GroupBy(y => y.C).All(g => g.Sum(y => y.A) > x.A)),
        ["Any group, a subquery over it"] = q => q.Where(x => q.Where(y => y.B >= x.A).GroupBy(y => y.C).Any(g => g.Count() > q.Count(z => z.A == x.A))),
        ["a join, the left side correlated"] = q => q.Where(x => q.Where(y => y.B == x.A).Join(q, y => y.A, z => z.C, (y, z) => new { y, z }).Any(p => p.z.B == x.B)),
        ["a join, the right side correlated"] = q => q.Where(x => q.Join(q.Where(z => z.B == x.A), y => y.A, z => z.C, (y, z) => new { y.C, z.B }).Any(p => p.C > 1)),
        ["a join, both sides correlated by a range"] = q => q.Where(x => q.Where(y => y.B > x.A).Join(q.Where(z => z.A < x.B), y => y.A, z => z.C, (y, z) => new { y.C, z.B }).Any(p => p.C > p.B)),
        ["a left join, the right side correlated"] = q => q.Where(x => q.Where(y => y.B == x.A).LeftJoin(q.Where(z => z.B == x.B), y => y.A, z => z.C, (y, z) => new { y.C, N = z == null }).Any(p => p.N)),
    };

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<Found>>> Values = new()
    {
        ["First"] = q => q.Where(x => x.A < 6).Select(x => new Found(x.A, q.Where(y => y.B == x.A).OrderBy(y => y.C).First().C)),
        ["First, guarded"] = q => q.Select(x => new Found(x.A, q.Any(y => y.B == x.A + 1) ? q.Where(y => y.B == x.A + 1).First().C : -1)),
        ["FirstOrDefault of a value"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A + 1).OrderByDescending(y => y.C).Select(y => y.C).FirstOrDefault())),
        ["FirstOrDefault of a nullable value"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A + 1).Select(y => (int?)y.C).FirstOrDefault() ?? -1)),
        ["First by a range"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).OrderBy(y => y.C).ThenBy(y => y.A).First().C)),
        ["Last"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).Last().C)),
        ["Last, guarded"] = q => q.Select(x => new Found(x.A, q.Any(y => y.B == x.A + 1) ? q.Where(y => y.B == x.A + 1).Last().C : -1)),
        ["SingleOrDefault"] = q => q.Where(x => x.A >= 4).Select(x => new Found(x.A, q.Where(y => y.A == x.A && y.B > 3).Select(y => y.C).SingleOrDefault())),
        ["ElementAtOrDefault"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).Select(y => y.C).ElementAtOrDefault(1))),
        ["MaxBy"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).MaxBy(y => y.C).B)),
        ["MinBy"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).MinBy(y => y.C).B)),
        ["Take"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).OrderBy(y => y.C).ThenBy(y => y.A).Take(3).Sum(y => y.C))),
        ["Take by a key"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).OrderBy(y => y.C).Take(2).Sum(y => y.C * x.B))),
        ["Skip and Take"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).OrderBy(y => y.C).Skip(1).Take(2).Count())),
        ["TakeLast"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).TakeLast(2).Sum(y => y.C))),
        ["SkipLast"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).SkipLast(1).Sum(y => y.C))),
        ["TakeWhile"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).TakeWhile(y => y.C > 1).Count())),
        ["SkipWhile by a key"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).SkipWhile(y => y.C > x.B).Count())),
        ["Reverse"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).Reverse().First().C)),
        ["Average of a few"] = q => q.Where(x => x.A < 6).Select(x => new Found(x.A, q.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2).Average(y => y.C))),
        ["Distinct"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).Select(y => y.C).Distinct().Count())),
        ["Distinct by a key"] = q => q.Select(x => new Found(x.A, q.Where(y => y.A == x.A).Select(y => y.C).Distinct().Sum())),
        ["Concat"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Select(y => y.C).Concat(q.Where(y => y.A == x.B).Select(y => y.C)).Sum())),
        ["Concat with rows of every outer row"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Select(y => y.C).Concat(q.Select(y => y.A)).Sum())),
        ["Union"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Select(y => y.C).Union(q.Where(y => y.A == x.B).Select(y => y.C)).Count())),
        ["Except"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Select(y => y.C).Except(q.Where(y => y.A == x.B).Select(y => y.C)).Count())),
        ["Intersect"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Select(y => y.C).Intersect(q.Where(y => y.A == x.B).Select(y => y.C)).Count())),
        ["groups"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).GroupBy(y => y.C).Count())),
        ["the largest group"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).GroupBy(y => y.C).Select(g => g.Count()).Max())),
        ["groups, weighed by the outer row"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).GroupBy(y => y.C).Sum(g => g.Sum(y => y.A * x.B) + x.C))),
        ["groups by a key that reads the outer row"] = q => q.Select(x => new Found(x.A, q.GroupBy(y => y.C > x.A).Select(g => g.Count()).Max())),
        ["the members of groups named as columns"] = q => q.Select(x => new Found(x.A, q.GroupBy(y => y.C).Select(g => new { A = g.Count(), B = x.B }).Where(r => r.A > x.A).Sum(r => r.B))),
        ["the first of the ordered groups"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B >= x.A).GroupBy(y => y.C).OrderByDescending(g => g.Count()).ThenBy(g => g.Key).Select(g => g.Key).First())),
    };

    public static TheoryData<string> FilterShapes => [.. Filters.Keys];
    public static TheoryData<string> ValueShapes => [.. Values.Keys];

    [Theory]
    [MemberData(nameof(FilterShapes))]
    public void A_filter_runs_in_the_engine(string shape) => Same(Filters[shape]);

    [Theory]
    [MemberData(nameof(ValueShapes))]
    public void A_value_is_computed_in_the_engine(string shape) => Same(Values[shape]);

    /// <summary>The rows listed are in the subquery's order.</summary>
    [Fact]
    public void Ordered_rows_are_listed_in_order()
    {
        Listed(q => q.Select(x => q.Where(y => y.B == x.A).OrderByDescending(y => y.C).ThenBy(y => y.A).Select(y => y.C * 10 + y.A).ToList()));
        Listed(q => q.Select(x => q.Where(y => y.B >= x.A).OrderBy(y => y.C).ThenByDescending(y => y.A).Take(4).Select(y => y.C * 10 + y.A).ToList()));
        Listed(q => q.Select(x => q.Where(y => y.B >= x.A).Select(y => y.C).Concat(q.Where(y => y.A == x.A).Select(y => y.B)).ToList()));

        static void Listed(Func<IQueryable<ClashRow>, IQueryable<List<int>>> query)
        {
            using var df = DataFrame.From<ClashRow>(Rows);
            var overFrames = query(df.AsQueryable<ClashRow>());

            Assert.Contains("100% Native Pushdown]", overFrames.Explain());
            Assert.Equal(query(Rows.AsQueryable()).ToArray(), overFrames.ToArray());
        }
    }

    /// <summary>First, Last and Single fail as LINQ's do, for a row that asks, and for no row that the code around keeps from asking.</summary>
    [Fact]
    public void A_missing_or_second_element_fails_only_where_it_is_asked_for()
    {
        using var df = DataFrame.From<ClashRow>(Rows);

        Fails("Sequence contains no elements", q => q.Select(x => q.Where(y => y.B == x.A + 1).First().C));
        Fails("Sequence contains no elements", q => q.Select(x => q.Where(y => y.B == x.A + 1).Last().C));
        Fails("Sequence contains no matching element", q => q.Select(x => q.First(y => y.B == x.A + 1).C));
        Fails("Sequence contains more than one matching element", q => q.Select(x => q.Single(y => y.B == x.A).C));

        Same(q => q.Where(x => x.A < 5 && q.Where(y => y.B == x.A + 1).Last().C > 1));
        Same(q => q.Where(x => x.A >= 5 || q.Where(y => y.B == x.A + 1).Last().C > 1));
        Same(q => q.Where(x => x.A >= 5 || q.Where(y => y.B == x.A + 1).First().C > 1));
        Same(q => q.Select(x => new Found(x.A, x.A < 5 ? q.Where(y => y.B == x.A + 1).First().C : x.A == 5 ? q.Single(y => y.A == x.A).C : 0)));

        void Fails(string message, Func<IQueryable<ClashRow>, IQueryable<int>> query)
        {
            Assert.StartsWith(message, Assert.Throws<InvalidOperationException>(() => query(Rows.AsQueryable()).ToArray()).Message);
            Assert.StartsWith(message, Assert.Throws<InvalidOperationException>(() => query(df.AsQueryable<ClashRow>()).ToArray()).Message);
        }
    }

    private record Reading(int Id, int Group, int? Key);

    /// <summary>MinBy passes over null keys, where an ascending order puts them first.</summary>
    [Fact]
    public void MinBy_passes_over_null_keys()
    {
        Reading[] readings = [new(1, 1, null), new(2, 1, 7), new(3, 1, 5), new(4, 2, null)];
        using var df = DataFrame.From<Reading>(readings);
        var q = df.AsQueryable<Reading>();

        Assert.Equal([3, 3, 3, 4], q.Select(x => new { V = q.Where(y => y.Group == x.Group).MinBy(y => y.Key).Id }).AsEnumerable().Select(r => r.V));
    }

    /// <summary>Count, Any, All and aggregates of the groups themselves: they counted the rows before they were grouped.</summary>
    [Fact]
    public void Groups_are_counted_not_their_rows()
    {
        using var df = DataFrame.From<ClashRow>(Rows);
        Assert.Equal(Answers(Rows.AsQueryable()), Answers(df.AsQueryable<ClashRow>()));
        Assert.Equal(6, df.AsQueryable<ClashRow>().GroupBy(y => y.C).Count());

        static object[] Answers(IQueryable<ClashRow> q) =>
        [
            q.GroupBy(y => y.C).Count(), q.Where(y => y.B > 1).GroupBy(y => y.C).LongCount(), q.GroupBy(y => new { y.C, y.A }).Count(), q.GroupBy(y => y.C, y => y.A).Count(),
            q.GroupBy(y => y.C).Count(g => g.Count() > 1), q.GroupBy(y => y.C).Any(), q.Where(y => y.B > 9).GroupBy(y => y.C).Any(), q.GroupBy(y => y.C).Any(g => g.Count() > 3),
            q.GroupBy(y => y.C).All(g => g.Count() > 0), q.GroupBy(y => y.C).All(g => g.Count() > 1), q.GroupBy(y => y.C).Max(g => g.Sum(y => y.A)), q.GroupBy(y => y.C).Average(g => g.Count()),
        ];
    }

    /// <summary>A zip of the correlated rows has no plan for many outer rows at once: it is refused, with a reason.</summary>
    [Fact]
    public void What_is_not_planned_is_refused()
    {
        using var df = DataFrame.From<ClashRow>(Rows);
        var q = df.AsQueryable<ClashRow>();

        Assert.Throws<PolarsPushdownException>(() => q.Where(x => q.Where(y => y.B == x.A).Zip(q, (y, z) => y.C - z.C).Any(d => d == x.B)).ToArray());
    }

    private static void Same<R>(Func<IQueryable<ClashRow>, IQueryable<R>> query)
    {
        using var df = DataFrame.From<ClashRow>(Rows);
        var overFrames = query(df.AsQueryable<ClashRow>());

        Assert.Contains("100% Native Pushdown]", overFrames.Explain());
        Assert.Equal(query(Rows.AsQueryable()).ToArray(), overFrames.ToArray());
    }
}
