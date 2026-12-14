using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// Subqueries inside subqueries, to any depth, reading the row around them or one further out: the whole query runs in
/// the engine and gives the rows LINQ to Objects does, in its order.
/// </summary>
public class LinqNestedSubqueryTests
{
    private record Reading(int Id, double? Value, int? Key);
    private record Found(int A, long N);

    private static readonly ClashRow[] Rows =
    [
        new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(1, 1, 2), new(2, 3, 2), new(1, 2, 3), new(4, 1, 5), new(5, 4, 4), new(2, 5, 1), new(4, 5, 2), new(3, 2, 7), new(6, 6, 3),
    ];

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>>> Filters = new()
    {
        ["the inner reads the middle"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == y.A))),
        ["the inner reads the outermost"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == x.A))),
        ["the inner reads both"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == y.A && z.B == x.B))),
        ["the inner reads neither"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == 3))),
        ["the middle reads no row"] = q => q.Where(x => x.A > 0 && q.Any(y => q.Any(z => z.C == y.A))),
        ["only the inner reads the outermost"] = q => q.Where(x => q.Any(y => q.Any(z => z.C == y.A && z.B == x.B && z.A > x.A))),
        ["three levels, a chain"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == y.A && q.Any(w => w.A == z.B)))),
        ["three levels, the innermost reads all"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == y.A && q.Any(w => w.A == z.B && w.B == y.C && w.C == x.C)))),
        ["four levels, each reads the outermost"] = q => q.Where(x => q.Any(y => y.B >= x.A && q.Any(z => z.C == x.C && z.A == y.B && q.Any(w => w.A <= x.B && w.B == z.B && !q.Any(v => v.A == w.C && v.B == x.A))))),
        ["All in Any"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Where(z => z.C == y.A).All(z => z.B > 1))),
        ["Any in All"] = q => q.Where(x => q.Where(y => y.B == x.A).All(y => q.Any(z => z.C == y.A && z.A != x.B))),
        ["All in All"] = q => q.Where(x => q.All(y => y.B != x.A || q.All(z => z.C != y.A || z.B >= x.B))),
        ["a sum in Any"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Where(z => z.C == y.C).Sum(z => z.A) > 2)),
        ["a sum compared with the outermost"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Where(z => z.C == y.C).Sum(z => z.A) > x.C)),
        ["a sum equal to the outermost"] = q => q.Where(x => q.Any(y => q.Where(z => z.A == y.A).Sum(z => z.B) == x.B + x.C)),
        ["a count that reads the outermost"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Count(z => z.C == y.C && z.A == x.A) == 0)),
        ["Contains in Any"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Where(z => z.B == y.B).Select(z => z.C).Contains(y.C))),
        ["Contains the outermost"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Where(z => z.B == y.B).Select(z => z.C).Contains(x.C))),
        ["Contains of values that read the row"] = q => q.Where(x => q.Select(y => y.A + x.B).Contains(x.C)),
        ["Contains of subqueries' values"] = q => q.Where(x => q.Select(y => q.Where(z => z.A == y.A).Max(z => z.C)).Contains(x.C)),
        ["not Any in not Any"] = q => q.Where(x => !q.Any(y => y.B == x.A && !q.Any(z => z.C == y.A && z.B == x.B))),
        ["comparisons on both levels"] = q => q.Where(x => q.Any(y => y.B > x.A && q.Any(z => z.C > y.A && z.B < x.B))),
        ["two in the middle"] = q => q.Where(x => q.Any(y => y.B == x.A && q.Any(z => z.C == y.A && z.B == x.B) && !q.Any(z => z.A == y.C && z.B == x.C))),
        ["either in the middle"] = q => q.Where(x => q.Any(y => y.B == x.A && (q.Any(z => z.C == y.A && z.B == x.B) || y.C == x.C))),
        ["a middle with steps of its own"] = q => q.Where(x => q.Select(y => new { K = y.B, V = y.A + y.C }).Where(y => y.K == x.A && q.Any(z => z.C == y.V && z.B == x.B)).Any()),
        ["a middle filtered twice"] = q => q.Where(x => q.Where(y => y.B == x.A).Where(y => q.Any(z => z.C == y.A && z.B == x.B)).Any(y => y.C > 1)),
        ["after a projection that asks"] = q => q.Where(x => q.Select(y => new { y.B, N = q.Count(z => z.A == y.A && z.C >= x.C) }).Any(y => y.B == x.A && y.N > 0)),
    };

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<Found>>> Values = new()
    {
        ["Any in a count"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A && q.Any(z => z.C == y.A)).Count())),
        ["Any that reads both in a count"] = q => q.Select(x => new Found(x.A, q.Count(y => y.B == x.A && q.Any(z => z.C == y.A && z.B == x.B)))),
        ["a max in a sum's filter"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A && y.C >= q.Where(z => z.A == y.A).Max(z => z.C)).Sum(y => y.B))),
        ["a sum in a sum's selector"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Sum(y => q.Where(z => z.A == y.A).Sum(z => z.C)))),
        ["a sum that reads both in a sum's selector"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Sum(y => q.Where(z => z.A == y.A && z.B != x.B).Sum(z => z.C)))),
        ["a selector that reads the row"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Sum(y => y.C * x.B))),
        ["three sums"] = q => q.Select(x => new Found(x.A, q.Where(y => y.B == x.A).Sum(y => q.Where(z => z.A == y.A).Sum(z => q.Where(w => w.B == z.C && w.C == x.C).Sum(w => w.A * y.B))))),
        ["no row found"] = q => q.Select(x => new Found(x.A, q.Count(y => y.B == x.A + 5 && q.Any(z => z.C == y.A && z.B == x.B)))),
        ["Any in a condition"] = q => q.Select(x => new Found(x.A, q.Any(y => y.B == x.A && q.Any(z => z.C == y.A && z.B == x.B)) ? 1 : 0)),
    };

    public static TheoryData<string> FilterShapes => [.. Filters.Keys];
    public static TheoryData<string> ValueShapes => [.. Values.Keys];

    [Theory]
    [MemberData(nameof(FilterShapes))]
    public void A_filter_runs_in_the_engine(string shape) => Same(Rows, Filters[shape]);

    [Theory]
    [MemberData(nameof(ValueShapes))]
    public void A_value_is_computed_in_the_engine(string shape) => Same(Rows, Values[shape]);

    /// <summary>No middle row, or no row at all: a sum and a count are 0, All holds.</summary>
    [Fact]
    public void Over_no_rows()
    {
        foreach (var query in Filters.Values) Same([], query);
        foreach (string shape in (string[])["Any in a count", "a sum in a sum's selector", "a sum that reads both in a sum's selector", "three sums"]) Same([], Values[shape]);
    }

    /// <summary>The values of the outermost row are matched with themselves: a null with a null, a NaN with a NaN, 0 with -0.</summary>
    [Fact]
    public void Keys_that_are_null_NaN_or_a_negative_zero()
    {
        Reading[] readings = [new(1, double.NaN, null), new(2, null, 1), new(3, -0.0, 1), new(4, 0.0, null), new(5, 1.5, 2), new(6, 2.5, 2)];

        Same(readings, q => q.Where(x => q.Any(y => y.Key == x.Key && q.Any(z => z.Id != y.Id && z.Value == x.Value))));
        Same(readings, q => q.Where(x => !q.Any(y => y.Key == x.Key && !q.Any(z => z.Id == y.Id && z.Value != x.Value))));
        Same(readings, q => q.Where(x => q.Any(y => y.Key != x.Key && q.Any(z => z.Key == x.Key && z.Id > y.Id))));
        Same(readings, q => q.Select(x => new Found(x.Id, q.Count(y => y.Id != x.Id && !q.Any(z => z.Id == y.Id && z.Value > x.Value)))));
        Same(readings, q => q.Select(x => new Found(x.Id, q.Count(y => y.Key == x.Key && !q.Any(z => z.Value == x.Value)))));

        // Rows alike in all the subquery reads of them are asked about once, and each gets the answer: two NaN, 0 and -0, two nulls.
        Reading[] alike = [new(1, double.NaN, 1), new(2, double.NaN, 1), new(3, -0.0, 1), new(4, 0.0, 1), new(5, null, 1), new(6, null, 1), new(7, 1.5, 2)];

        Same(alike, q => q.Where(x => q.Any(y => y.Id > 1 && q.Any(z => z.Id == y.Id && !(z.Value == x.Value)))));
        Same(alike, q => q.Where(x => q.Any(y => y.Key == 1 && q.Any(z => z.Id == y.Id && z.Value == x.Value))));
        Same(alike, q => q.Select(x => new Found(x.Id, q.Count(y => q.Any(z => z.Id == y.Id && !(z.Value == x.Value))))));
        Same(alike, q => q.Select(x => new Found(x.Id, q.Count(y => y.Key == x.Key && q.Any(z => z.Id == y.Id && z.Value != x.Value)))));
    }

    /// <summary>Each subquery over a table of its own, the middle one compiled whole: every one reads its own table.</summary>
    [Fact]
    public void Three_tables()
    {
        ClashRow[] a = [new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(4, 1, 5)];
        ClashRow[] b = [new(5, 1, 1), new(6, 2, 2), new(7, 3, 3), new(8, 4, 4)];
        ClashRow[] c = [new(0, 2, 5), new(0, 1, 6), new(0, 9, 7), new(0, 1, 8)];
        using var da = DataFrame.From<ClashRow>(a);
        using var db = DataFrame.From<ClashRow>(b);
        using var dc = DataFrame.From<ClashRow>(c);

        int[] actual = [.. Query(da.AsQueryable<ClashRow>(), db.AsQueryable<ClashRow>(), dc.AsQueryable<ClashRow>())];

        Assert.Equal([1, 2, 4], actual);
        Assert.Equal([.. Query(a.AsQueryable(), b.AsQueryable(), c.AsQueryable())], actual);

        static IQueryable<int> Query(IQueryable<ClashRow> p, IQueryable<ClashRow> q, IQueryable<ClashRow> r) =>
            p.Where(x => q.Where(y => y.B == x.A && r.Any(z => z.C == y.A && z.B == x.B)).OrderBy(y => y.C).Take(1).Any()).Select(x => x.A);
    }

    /// <summary>The rows a subquery keeps are listed in their own order, whatever it joins to ask its questions.</summary>
    [Fact]
    public void Values_are_listed_in_the_order_of_their_rows()
    {
        Listed(q => q.Select(x => q.Where(y => y.B >= x.A && q.Any(z => z.C == y.A && z.B != x.B)).Select(y => y.C * 10 + y.A).ToList()));
        Listed(q => q.Select(x => q.Where(y => y.B == x.A && !q.Any(z => z.C == y.A && z.B > x.B)).Select(y => y.C * 10 + y.A).ToList()));

        static void Listed(Func<IQueryable<ClashRow>, IQueryable<List<int>>> query)
        {
            using var df = DataFrame.From<ClashRow>(Rows);
            var overFrames = query(df.AsQueryable<ClashRow>());

            Assert.Contains("100% Native Pushdown]", overFrames.Explain());
            Assert.Equal(query(Rows.AsQueryable()).ToArray(), overFrames.ToArray());
        }
    }

    private static void Same<T, R>(T[] rows, Func<IQueryable<T>, IQueryable<R>> query)
    {
        using var df = DataFrame.From<T>(rows);
        var overFrames = query(df.AsQueryable<T>());

        Assert.Contains("100% Native Pushdown]", overFrames.Explain());
        Assert.Equal(query(rows.AsQueryable()).ToArray(), overFrames.ToArray());
    }
}
