#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// The whole element a subquery's First, Last, Single or ElementAt gives: one join for all rows, not a query for each,
/// and steps after it may test it and read its members.
/// </summary>
public class LinqSubqueryWholeElementTests
{
    private record Outer(int Id, int Key);
    private record Item(int Key, int Value, string? Name, double? Price, DayOfWeek Day, DateTime At);
    private readonly record struct Point(int Key, int Value, double? Price, bool Flag);

    private static readonly Outer[] Rows = [new(1, 3), new(2, 5), new(3, 9), new(4, 3), new(5, 6)];
    private static readonly Item[] Items =
    [
        new(3, 1, "a", 1.5, DayOfWeek.Monday, new(2026, 1, 2)), new(3, 2, null, null, DayOfWeek.Sunday, new(2026, 1, 3)), new(5, 7, "c", 2, DayOfWeek.Friday, new(2026, 2, 1)),
        new(6, 0, null, null, DayOfWeek.Sunday, default), new(7, 4, "e", 3, DayOfWeek.Tuesday, new(2026, 3, 1)),
    ];
    private static readonly Point[] Points = [new(3, 1, 1.5, true), new(3, 2, null, false), new(5, 0, null, false)];

    private static readonly Dictionary<string, Func<IQueryable<Outer>, IQueryable<Item>, IQueryable<object>>> Shapes = new()
    {
        ["the first or none"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).OrderByDescending(y => y.Value).FirstOrDefault() }),
        ["by a predicate"] = (q, r) => q.Select(x => new { x.Id, V = r.FirstOrDefault(y => y.Key == x.Key && y.Value > 1) }),
        ["the first"] = (q, r) => q.Where(x => x.Id != 3).Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).First() }),
        ["the last or none"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).LastOrDefault() }),
        ["the only one or none"] = (q, r) => q.Select(x => new { x.Id, V = r.SingleOrDefault(y => y.Key == x.Key && y.Value != 2) }),
        ["the second or none"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).ElementAtOrDefault(1) }),
        ["by a range"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key > x.Key).OrderBy(y => y.Key).FirstOrDefault() }),
        ["of all rows"] = (q, r) => q.Select(x => new { x.Id, V = r.OrderBy(y => y.Value).First() }),
        ["none of all rows"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Value > 99).FirstOrDefault() }),
        ["two of them"] = (q, r) => q.Select(x => new { A = r.Where(y => y.Key == x.Key).FirstOrDefault(), x.Id, B = r.Where(y => y.Key == x.Key).OrderByDescending(y => y.Value).FirstOrDefault() }),
        ["beside the row"] = (q, r) => q.Select(x => new { x, V = r.Where(y => y.Key == x.Key).FirstOrDefault() }),
        ["an object built of it"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).Select(y => new { y.Value, W = y.Value + 1 }).FirstOrDefault() }),
        ["an object built of both"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Select(y => new { Value = y.Value * 10, Both = y.Value + x.Id }).FirstOrDefault() }),
        ["a let, tested and read"] = (q, r) => from x in q let v = r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).FirstOrDefault() where v != null select new { x.Id, v.Value, v.Name, v.Day },
        ["a let, none"] = (q, r) => from x in q let v = r.Where(y => y.Key == x.Key).FirstOrDefault() where v == null select new { x.Id },
        ["a let, ordered by it"] = (q, r) => from x in q let v = r.Where(y => y.Key == x.Key).FirstOrDefault() where v != null orderby v.Value descending, x.Id select new { x.Id, v },
        ["a let, then another subquery"] = (q, r) => from x in q let v = r.Where(y => y.Key == x.Key).FirstOrDefault() where v != null select new { x.Id, N = r.Count(y => y.Value > v.Value) },
        ["selected, then read"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).FirstOrDefault() }).Where(t => t.V != null).Select(t => new { t.Id, t.V!.Name, t.V.Price }),
        ["beside a position"] = (q, r) => q.Select((x, i) => new { i, V = r.Where(y => y.Key == x.Key).FirstOrDefault() }),
    };

    /// <summary>The element alone: the engine joins, and the element is taken from the row it comes in.</summary>
    private static readonly Dictionary<string, Func<IQueryable<Outer>, IQueryable<Item>, IQueryable<object?>>> Alone = new()
    {
        ["alone"] = (q, r) => q.Select(x => r.Where(y => y.Key == x.Key).FirstOrDefault()),
        ["alone, by a position"] = (q, r) => q.Select((x, i) => r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).FirstOrDefault()),
        ["alone, chosen by the position"] = (q, r) => q.Select((x, i) => r.Where(y => y.Value == i).FirstOrDefault()),
        ["alone, after a let"] = (q, r) => from x in q let k = x.Key + 2 select r.Where(y => y.Key == k).FirstOrDefault(),
        ["held, then alone"] = (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).FirstOrDefault() }).Select(t => t.V),
        ["an object alone"] = (q, r) => q.Select(x => r.Where(y => y.Key == x.Key).Select(y => new { y.Value, y.Name }).FirstOrDefault()),
    };

    public static TheoryData<string> Members => [.. Shapes.Keys];
    public static TheoryData<string> Elements => [.. Alone.Keys];

    [Theory]
    [MemberData(nameof(Members))]
    public void The_element_is_a_member_of_the_row(string shape) => Assert.Contains("100% Native Pushdown]", Same(Rows, Items, Shapes[shape]));

    [Theory]
    [MemberData(nameof(Elements))]
    public void The_element_is_the_row(string shape) => Assert.Contains("JOIN", Same(Rows, Items, Alone[shape]));

    [Fact]
    public void Over_no_rows()
    {
        foreach (var query in Shapes.Values)
        {
            Same([], Items, query);
        }
        Same(Rows, [], Shapes["the first or none"]);
        Same(Rows, [], Shapes["two of them"]);
        Same(Rows, [], Alone["alone"]);
    }

    /// <summary>A struct is never null: without a row it is its default.</summary>
    [Fact]
    public void A_struct_without_a_row_is_its_default()
    {
        Same(Rows, Points, (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).FirstOrDefault() }));
        Same(Rows, Points, (q, r) => q.Select(x => new { x.Id, V = r.Where(y => y.Key == x.Key).LastOrDefault() }));
        Same(Rows, Points, (q, r) => q.Select(x => r.Where(y => y.Key == x.Key).FirstOrDefault()));
        Same(Rows, [], (IQueryable<Outer> q, IQueryable<Point> r) => q.Select(x => new { x.Id, V = r.FirstOrDefault() }));
    }

    [Fact]
    public void What_LINQ_throws_is_thrown()
    {
        using var left = DataFrame.From<Outer>(Rows);
        using var right = DataFrame.From<Item>(Items);
        var q = left.AsQueryable<Outer>();
        var r = right.AsQueryable<Item>();

        Assert.Throws<InvalidOperationException>(() => q.Select(x => new { x.Id, V = r.First(y => y.Key == x.Key) }).ToArray());
        Assert.Throws<InvalidOperationException>(() => q.Select(x => new { x.Id, V = r.SingleOrDefault(y => y.Key == x.Key) }).ToArray());
    }

    /// <summary>Checks the query against LINQ to Objects and returns what it explains.</summary>
    private static string Same<T, U, R>(T[] rows, U[] others, Func<IQueryable<T>, IQueryable<U>, IQueryable<R>> query)
    {
        using var left = DataFrame.From<T>(rows);
        using var right = DataFrame.From<U>(others);
        var overFrames = query(left.AsQueryable<T>(), right.AsQueryable<U>());

        Assert.Equal(query(rows.AsQueryable(), others.AsQueryable()).ToArray(), overFrames.ToArray());
        return overFrames.Explain();
    }
}
