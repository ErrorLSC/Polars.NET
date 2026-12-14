#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A SelectMany over a query of its own whose operators read the outer row (the first rows of each, a grouping, ...):
/// the whole query runs in the engine and gives the rows LINQ to Objects does, in its order.
/// </summary>
public class LinqLateralTests
{
    private record Pair(int X, int Y);
    private record Maybe(int X, int? Y);
    private readonly record struct Point(int A, int B, int C);
    private record Reading(int Id, double Value, int? Key);

    private static readonly ClashRow[] Rows =
    [
        new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(1, 1, 2), new(2, 3, 2), new(1, 2, 3), new(4, 1, 5), new(5, 4, 4), new(2, 5, 1), new(4, 5, 2), new(3, 2, 7), new(6, 6, 3),
    ];
    private static readonly ClashRow[] Others = [new(7, 1, 9), new(8, 2, 4), new(9, 1, 4), new(7, 2, 6), new(8, 1, 2), new(1, 3, 3), new(2, 2, 6), new(3, 9, 1)];

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Pair>>> Pairs = new()
    {
        ["the first two"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) select new Pair(x.C, y.A),
        ["the first two, of itself"] = (q, r) => from x in q from y in q.Where(y => y.B == x.A).OrderByDescending(y => y.C).ThenBy(y => y.A).Take(2) select new Pair(x.C, y.C),
        ["the first two, by a range"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C).OrderBy(y => y.A).Take(2) select new Pair(x.A, y.A),
        ["the first two, by a key and a range"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A && y.C >= x.B).Take(2) select new Pair(x.A, y.A),
        ["the second"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Skip(1).Take(1) select new Pair(x.A, y.A),
        ["the last"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).TakeLast(1) select new Pair(x.A, y.A),
        ["all but the last"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).SkipLast(1) select new Pair(x.A, y.A),
        ["ordered"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderByDescending(y => y.C) select new Pair(x.A, y.A),
        ["ordered by the row"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).OrderBy(y => y.C * (x.B - 2)).Take(2) select new Pair(x.A, y.A),
        ["reversed"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Reverse() select new Pair(x.A, y.A),
        ["distinct values"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).Select(y => y.C).Distinct() select new Pair(x.A, y),
        ["distinct by"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).DistinctBy(y => y.C) select new Pair(x.A, y.A),
        ["values that read the row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(2).Select(y => y.C * 10 + x.B) select new Pair(x.A, y),
        ["values that read the row, first"] = (q, r) => from x in q from y in r.Select(y => new { K = y.B, V = y.C + x.B }).Where(y => y.K == x.A).OrderBy(y => y.V).Take(2) select new Pair(x.A, y.V),
        ["a limit, then a condition"] = (q, r) => from x in q from y in r.OrderBy(y => y.C).Take(5).Where(y => y.B == x.A) select new Pair(x.A, y.A),
        ["a condition after the limit"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) where y.A > x.C select new Pair(x.A, y.A),
        ["groups"] = (q, r) => from x in q from g in r.Where(y => y.B <= x.A).GroupBy(y => y.B).Select(g => new { g.Key, N = g.Count() }) select new Pair(x.A, g.Key * 100 + g.N),
        ["groups of a join"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).Join(q, y => y.C, z => z.A, (y, z) => new { y.A, z.B }).OrderBy(v => v.B).ThenBy(v => v.A).Take(2) select new Pair(x.A, v.A * 10 + v.B),
        ["two parts"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Select(y => y.C).Concat(q.Where(z => z.B == x.A).Select(z => z.A)) select new Pair(x.A, y),
        ["the condition on the row alone"] = (q, r) => from x in q from y in r.Where(y => x.A > 2).OrderBy(y => y.C).Take(2) select new Pair(x.A, y.A),
        ["a subquery inside"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A && q.Any(z => z.C == y.C && z.B == x.B)).OrderBy(y => y.A).Take(2) select new Pair(x.A, y.A),
        ["two in a row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) from z in q.Where(z => z.C >= y.B && z.B == x.B).OrderBy(z => z.C).Take(1) select new Pair(x.A * 10 + y.A, z.C),
        ["the second reads the first alone"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(2) from z in q.Where(z => z.A == y.B).Take(1) select new Pair(x.A * 10 + y.A, z.C),
        ["one in another"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).SelectMany(y => q.Where(z => z.B <= y.B && z.C <= x.C).OrderBy(z => z.A).Take(1), (y, z) => new { y.A, z.C }).Take(3) select new Pair(x.A, v.A * 10 + v.C),
        ["after a let"] = (q, r) => from x in q let k = x.A + 1 from y in r.Where(y => y.B == k).OrderBy(y => y.C).Take(1) select new Pair(x.A + k, y.A),
        ["after an object a let builds"] = (q, r) => from x in q let key = new { x.A, B = x.B + 1 } from y in r.Where(y => y.B == key.A && y.C > key.B).OrderBy(y => y.C).Take(1) select new Pair(key.B, y.A),
        ["after a filter and an order"] = (q, r) => from x in q where x.A < 4 orderby x.C, x.B from y in r.Where(y => y.B == x.A).Take(1) select new Pair(x.C, y.A),
        ["after a join"] = (q, r) => from x in q join w in r on x.A equals w.B from y in r.Where(y => y.B == w.B && y.C <= x.C + 1).OrderBy(y => y.A).Take(1) select new Pair(x.A * 10 + w.A, y.A),
        ["over groups"] = (q, r) => from g in q.GroupBy(x => x.A).Select(g => new { g.Key, N = g.Count() }) from y in r.Where(y => y.B == g.Key).OrderBy(y => y.C).Take(OfEach) select new Pair(g.Key * 10 + g.N, y.A),
        ["ordered afterwards"] = (q, r) => (from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) orderby y.A descending, x.C select new Pair(x.C, y.A)).Take(4),
        ["grouped afterwards"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) group new { x, y } by y.A into g select new Pair(g.Key, g.Sum(p => p.x.C)),
        ["in a subquery, whose row the chosen rows alone read"] = (q, r) => from x in q select new Pair(x.A, r.SelectMany(y => q.Where(z => z.C >= y.B && z.B <= x.B).OrderBy(z => z.C).Take(2), (y, z) => z.C).Sum()),
        ["in a subquery"] = (q, r) => from x in q select new Pair(x.A, (from y in r where y.B == x.A from z in q.Where(z => z.C >= y.B && z.B <= x.B).OrderBy(z => z.C).Take(2) select z.C).Sum()),
    };

    private const int OfEach = 1;

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Maybe>>> OrNothing = new()
    {
        ["the first"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["the first two, by a range"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C + 2).OrderBy(y => y.A).Take(2).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["by a key and the row alone"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A && x.C > 2).OrderBy(y => y.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["a range without a limit"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C + 2).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["the row alone"] = (q, r) => from x in q from y in r.Where(y => x.A > 2).OrderBy(y => y.C).Take(2).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["two in a row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(1).DefaultIfEmpty() from z in r.Where(z => z.A == x.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, z == null ? (y == null ? null : y.A) : z.C),
        ["without a row"] = (q, r) => from x in q where !r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).Any() select new Maybe(x.A, null),
        ["a missing row filtered"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty() where y == null select new Maybe(x.A, null),
        ["numbers, 0 for none"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).OrderBy(y => y.C).Select(y => y.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, v),
    };

    public static TheoryData<string> PairShapes => [.. Pairs.Keys];
    public static TheoryData<string> OrNothingShapes => [.. OrNothing.Keys];

    [Theory]
    [MemberData(nameof(PairShapes))]
    public void Each_row_with_the_rows_chosen_for_it(string shape) => Same(Rows, Others, Pairs[shape]);

    [Theory]
    [MemberData(nameof(OrNothingShapes))]
    public void A_row_without_any_comes_once(string shape) => Same(Rows, Others, OrNothing[shape]);

    [Fact]
    public void Over_no_rows()
    {
        foreach (var query in Pairs.Values)
        {
            Same([], Others, query);
            Same(Rows, [], query);
        }
        foreach (var query in OrNothing.Values)
        {
            Same([], Others, query);
            Same(Rows, [], query);
        }
    }

    [Fact]
    public void Whole_rows_in_the_result()
    {
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2)));
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2), (x, y) => new { x, y }));
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty(), (x, y) => new { x, y }));
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1), (x, y) => x));
    }

    /// <summary>The element of a struct is never null: a row without any has its default.</summary>
    [Fact]
    public void A_missing_struct_is_its_default()
    {
        Point[] points = [new(7, 1, 9), new(8, 2, 4), new(9, 1, 4), new(7, 2, 6)];

        Same(Rows, points, (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty() select new { x.A, y.C, y.B });
        Same(Rows, points, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty()));
    }

    /// <summary>== of the rows decides, as LINQ to Objects': a null key matches a null, a NaN nothing, 0 matches -0.</summary>
    [Fact]
    public void Keys_that_are_null_NaN_or_a_negative_zero()
    {
        Reading[] readings = [new(1, double.NaN, null), new(2, 0.0, 1), new(3, -0.0, 1), new(4, double.NaN, null), new(5, 1.5, 2)];

        Same(readings, readings, (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderByDescending(y => y.Id).Take(1) select new Pair(x.Id, y.Id));
        Same(readings, readings, (q, r) => from x in q from y in r.Where(y => y.Value == x.Value).OrderByDescending(y => y.Id).Take(1).DefaultIfEmpty() select new { x.Id, Other = y == null ? 0 : y.Id });
        Same(readings, readings, (q, r) => from x in q from y in r.Where(y => y.Value <= x.Value && y.Key == x.Key).OrderByDescending(y => y.Id).Take(2) select new Pair(x.Id, y.Id));
    }

    /// <summary>What has no plan says so, instead of failing on the outer row's name.</summary>
    [Fact]
    public void What_does_not_translate_is_named()
    {
        using var left = DataFrame.From<ClashRow>(Rows);
        IQueryable<ClashRow> q = left.AsQueryable<ClashRow>();

        Refused(q.SelectMany(x => q.Where(y => y.B == x.A).Take(x.B), (x, y) => new Pair(x.A, y.A)), "The sequence of a SelectMany reads the outer row", "Take(x.B)");
        Refused(q.GroupBy(x => x.A).SelectMany(g => q.Where(y => y.B == g.Key).OrderBy(y => y.C).Take(1), (g, y) => new Pair(g.Key, y.A)));

        static void Refused(IQueryable<Pair> query, params string[] reasons)
        {
            string message = Assert.Throws<PolarsPushdownException>(() => query.ToArray()).Message;
            Assert.All(reasons, reason => Assert.Contains(reason, message));
        }
    }

    private static void Same<T, U, R>(T[] rows, U[] others, Func<IQueryable<T>, IQueryable<U>, IQueryable<R>> query)
    {
        using var left = DataFrame.From<T>(rows);
        using var right = DataFrame.From<U>(others);
        var overFrames = query(left.AsQueryable<T>(), right.AsQueryable<U>());

        Assert.Contains("100% Native Pushdown]", overFrames.Explain());
        Assert.Equal(query(rows.AsQueryable(), others.AsQueryable()).ToArray(), overFrames.ToArray());
    }
}
