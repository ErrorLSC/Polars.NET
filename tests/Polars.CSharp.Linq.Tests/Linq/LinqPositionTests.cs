#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Select, Where, TakeWhile and SkipWhile by a lambda that also takes the row's position: the engine numbers the rows as
/// they come at that point of the query, as LINQ to Objects does.
/// </summary>
public class LinqPositionTests
{
    private record Pair(int X, int Y);
    private record Named(string position, int i, int index);

    private static readonly ClashRow[] Rows =
    [
        new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(1, 1, 2), new(2, 3, 2), new(1, 2, 3), new(4, 1, 5), new(5, 4, 4), new(2, 5, 1), new(4, 5, 2), new(3, 2, 7), new(6, 6, 3),
    ];
    private static readonly ClashRow[] Others = [new(7, 1, 9), new(8, 2, 4), new(9, 1, 4), new(7, 2, 6), new(8, 1, 2), new(1, 3, 3), new(2, 2, 6), new(3, 9, 1)];

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<object>>> Native = new()
    {
        ["a value and its position"] = (q, r) => q.Select((x, i) => new Pair(x.A, i)),
        ["the position alone"] = (q, r) => q.Select((x, i) => i).Select(i => new Pair(i, i + 1)),
        ["computed with the position"] = (q, r) => q.Select((x, i) => new Pair(x.A * 10 + i, i % 3)),
        ["the whole row and its position"] = (q, r) => q.Select((x, i) => new { x, i }),
        ["the whole row, then its members"] = (q, r) => q.Select((x, i) => new { x, i }).Where(t => t.i > 2 && t.x.A < 5).OrderBy(t => t.x.B).ThenBy(t => t.i).Select(t => new Pair(t.x.C, t.i)),
        ["the row as it is"] = (q, r) => q.Select((x, i) => x),
        ["of single values"] = (q, r) => q.Select(x => x.B).Select((b, i) => new Pair(b, i)),
        ["a condition on the position"] = (q, r) => q.Where((x, i) => i % 2 == 0),
        ["a condition on both"] = (q, r) => q.Where((x, i) => x.A > 1 && i < 8).Select(x => new Pair(x.A, x.C)),
        ["of single values, filtered"] = (q, r) => q.Select(x => x.B).Where((b, i) => b > i - 4).Select(b => new Pair(b, 0)),
        ["after a filter"] = (q, r) => q.Where(x => x.A > 1).Select((x, i) => new Pair(x.A, i)),
        ["after an order"] = (q, r) => q.OrderBy(x => x.B).ThenByDescending(x => x.C).Select((x, i) => new Pair(x.A, i)),
        ["before a filter"] = (q, r) => q.Select((x, i) => new Pair(x.A, i)).Where(p => p.X == 2),
        ["before an order"] = (q, r) => q.Select((x, i) => new Pair(x.A, i)).OrderByDescending(p => p.X).ThenBy(p => p.Y),
        ["after a limit"] = (q, r) => q.Skip(3).Take(5).Select((x, i) => new Pair(x.A, i)),
        ["reversed"] = (q, r) => q.Reverse().Select((x, i) => new Pair(x.A, i)),
        ["twice"] = (q, r) => q.Where((x, i) => i != 2).Where((x, i) => i != 2).Select((x, i) => new Pair(x.A, i)),
        ["after groups"] = (q, r) => q.GroupBy(x => x.A).Select(g => new { g.Key, N = g.Count() }).Select((g, i) => new Pair(g.Key * 10 + g.N, i)),
        ["grouped by it"] = (q, r) => q.Select((x, i) => new { x.A, Page = i / 5 }).GroupBy(t => t.Page).Select(g => new Pair(g.Key, g.Sum(t => t.A))),
        ["distinct rows after it"] = (q, r) => q.Select((x, i) => new { x, Half = i / 6 }).Distinct().Select(t => new Pair(t.x.A, t.Half)),
        ["after a join"] = (q, r) => q.Join(r, x => x.A, y => y.B, (x, y) => new { x, y }).Select((t, i) => new Pair(t.x.C * 10 + t.y.A, i)),
        ["after a join, filtered"] = (q, r) => q.Join(r, x => x.A, y => y.B, (x, y) => new { x, y }).Where((t, i) => i > 1).Select(t => new Pair(t.x.C, t.y.A)),
        ["joined by it"] = (q, r) => q.Select((x, i) => new { x.C, i }).Join(r.Select((y, i) => new { y.A, i }), x => x.i, y => y.i, (x, y) => new Pair(x.C, y.A)),
        ["while"] = (q, r) => q.TakeWhile((x, i) => x.A > i - 4),
        ["after while"] = (q, r) => q.SkipWhile((x, i) => x.A + i < 7).Select(x => new Pair(x.A, x.B)),
        ["while, then distinct rows"] = (q, r) => q.TakeWhile((x, i) => i < 9).Distinct(),
        ["of an uncorrelated sequence"] = (q, r) => from x in q from y in r.Select((y, i) => new Pair(y.A, i)) where y.Y < 2 select new Pair(x.A, y.X),
        ["positions, then the rows of each"] = (q, r) => from x in q from y in r.Select((y, i) => new { y.B, I = i }).Where(y => y.B == x.A).OrderByDescending(y => y.I).Take(1) select new Pair(x.A, y.I),
        ["the rows of each, then positions"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Select((y, i) => new { y.A, I = i }) select new Pair(x.A, y.A * 10 + y.I),
        ["the rows of each at even positions"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).Where((y, i) => i % 2 == 0) select new Pair(x.A, y.A),
        ["in a subquery"] = (q, r) => q.Select(x => new Pair(x.A, r.Select((y, i) => new { y.B, I = i }).Where(y => y.B == x.A).Sum(y => y.I))),
        ["in a subquery, counted"] = (q, r) => q.Select(x => new Pair(x.A, r.Where((y, i) => i % 2 == 0).Count(y => y.B == x.A))),
        ["in a subquery's test"] = (q, r) => q.Where(x => r.Where((y, i) => i < 3).Any(y => y.B == x.A)),
        ["in a subquery's test, the last operator"] = (q, r) => q.Where(x => r.Where(y => y.B == x.A).Where((y, i) => i == 1).Any()),
        ["in a subquery's list"] = (q, r) => q.Where(x => r.Where((y, i) => i < 3).Select(y => y.B).Contains(x.A)),
    };

    public static TheoryData<string> Shapes => [.. Native.Keys];

    [Theory]
    [MemberData(nameof(Shapes))]
    public void Positions_are_those_of_the_rows_at_that_point(string shape) => Same(Rows, Others, Native[shape]);

    [Fact]
    public void Over_no_rows()
    {
        foreach (var query in Native.Values) Same([], Others, query);
    }

    /// <summary>A column may have the name of the lambda's index parameter.</summary>
    [Fact]
    public void A_column_named_as_the_index_parameter()
    {
        Named[] rows = [new("a", 7, 9), new("b", 5, 8), new("c", 6, 7)];

        Same(rows, rows, (q, r) => q.Select((x, i) => new { x.i, At = i }));
        Same(rows, rows, (q, r) => q.Select((x, index) => new { x.index, x.position, At = index }));
        Same(rows, rows, (q, r) => q.Where((x, i) => i < 2));
        Same(rows, rows, (q, r) => q.Where(x => r.Where((y, i) => i < 2).Any(y => y.i == x.i)));
        Same(rows, rows, (q, r) => q.Select(x => new { x.i, N = r.Where((y, i) => i > 0).Count() }));
    }

    [Fact]
    public void A_function_of_the_users_beside_the_position()
    {
        Same(Rows, Others, (q, r) => q.Where(x => x.A > 1).Select((x, i) => new Pair(Own(x.A), i)));
        Same(Rows, Others, (q, r) => q.Where((x, i) => Own(x.A) > i).Select(x => new Pair(x.A, x.B)));
    }

    /// <summary>
    /// A function of the whole row, or of the position, runs where it would in a lambda without the position: in .NET in the
    /// last Select, refused in a Where.
    /// </summary>
    [Fact]
    public void A_function_of_the_whole_row_beside_the_position()
    {
        using var frame = DataFrame.From<ClashRow>(Rows);
        IQueryable<ClashRow> q = frame.AsQueryable<ClashRow>();

        Assert.Equal(Rows.Select((x, i) => new Pair(Whole(x), i)), q.Select((x, i) => new Pair(Whole(x), i)).ToArray());
        Assert.Equal(Rows.Where(x => x.A > 1).Select((x, i) => Whole(x) + i), q.Where(x => x.A > 1).Select((x, i) => Whole(x) + i).ToArray());
        Assert.Throws<PolarsPushdownException>(() => q.Where((x, i) => Whole(x) > i).ToArray());
        Same(Rows, Others, (q, r) => q.Select((x, i) => new Pair(Own(i), x.A)));
    }

    /// <summary>A subquery that reads the position of the row around it.</summary>
    [Fact]
    public void The_position_inside_a_subquery()
    {
        Same(Rows, Others, (q, r) => q.Select((x, i) => new Pair(i, r.Count(y => y.C > i && y.B <= x.A))));
        Same(Rows, Others, (q, r) => q.Select((x, i) => new Pair(x.A, r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(i).Sum(y => y.A))));
        Same(Rows, Others, (q, r) => q.Where((x, i) => r.Any(y => y.C == i)));
        Same(Rows, Others, (q, r) => q.Where((x, i) => r.Any(y => y.C == i)).Distinct().Select(x => new Pair(x.A, x.B)));
        Same(Rows, Others, (q, r) => q.Select(x => x.B).Where((b, i) => r.Any(y => y.C == i && y.B < b)));
        Same(Rows, Others, (q, r) => q.Select(x => x.B).Select((b, i) => b * 100 + r.Count(y => y.C > i)));
    }

    private static int Whole(ClashRow row) => row.A * 100 + row.B * 10 + row.C;

    private static int Own(int value) => value * 7 % 11;

    private static void Same<T, R>(T[] rows, T[] others, Func<IQueryable<T>, IQueryable<T>, IQueryable<R>> query)
    {
        using var left = DataFrame.From<T>(rows);
        using var right = DataFrame.From<T>(others);
        var overFrames = query(left.AsQueryable<T>(), right.AsQueryable<T>());

        Assert.Contains("100% Native Pushdown", overFrames.Explain());
        Assert.Equal(query(rows.AsQueryable(), others.AsQueryable()).ToArray(), overFrames.ToArray());
    }
}
