#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A few rows, each with a query of its own over a far larger table: the larger table's rows are filtered by the few
/// rows' keys before they are sorted, ranked or grouped, and the result is LINQ to Objects' still.
/// </summary>
public class LinqFewOuterRowsTests
{
    private record Few(int Id, int Key, long Wide, int? Maybe, double Real, string Name);
    private record Many(int Id, int Key, int? Maybe, double Real, string Name, int Value);
    private record Pair(int Id, int Value);

    private static readonly Few[] Outer =
    [
        new(1, 3, 3, 3, 0.0, "a3"), new(2, 5, 5, null, -0.0, "a5"), new(3, 3, 3, 4, double.NaN, "a3"), new(4, -1, -1, -1, 2.0, "none"), new(5, 7, 7, null, 1.0, "a7"),
    ];

    private static readonly Many[] Inner =
    [
        .. Enumerable.Range(0, 3000).Select(i => new Many(
            i,
            i * 7 % 50,
            i % 11 == 0 ? null : i * 7 % 50,
            (i % 5) switch { 0 => double.NaN, 1 => -0.0, 2 => 0.0, _ => i % 5 },
            $"a{i * 7 % 50}",
            i * 37 % 101)),
    ];

    private static readonly Dictionary<string, Func<IQueryable<Few>, IQueryable<Many>, IQueryable<Pair>>> Filtered = new()
    {
        ["the first three"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Take(3) select new Pair(x.Id, y.Id),
        ["the first three, in the table's order"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).Take(3) select new Pair(x.Id, y.Id),
        ["the last two"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).TakeLast(2) select new Pair(x.Id, y.Id),
        ["reversed"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Reverse().Take(2) select new Pair(x.Id, y.Id),
        ["or nothing"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Take(2).DefaultIfEmpty() select new Pair(x.Id, y == null ? -5 : y.Id),
        ["a null key with a null"] = (q, r) => from x in q from y in r.Where(y => y.Maybe == x.Maybe).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["a null key with a null, or nothing"] = (q, r) => from x in q from y in r.Where(y => y.Maybe == x.Maybe).OrderBy(y => y.Value).Take(2).DefaultIfEmpty() select new Pair(x.Id, y == null ? -5 : y.Id),
        ["NaN and negative zero"] = (q, r) => from x in q from y in r.Where(y => y.Real == x.Real).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["text"] = (q, r) => from x in q from y in r.Where(y => y.Name == x.Name).OrderByDescending(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["a wider type"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Wide).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["two keys"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key && y.Maybe == x.Maybe).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["a key computed from the row"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key + 2).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["a key and a range"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key && y.Value > 50).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["a condition after the limit"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Take(4) where y.Value > x.Id select new Pair(x.Id, y.Id),
        ["few rows after a filter and a limit"] = (q, r) => from x in q.OrderByDescending(x => x.Id).Take(3) from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Take(2) select new Pair(x.Id, y.Id),
        ["the first value"] = (q, r) => q.Select(x => new Pair(x.Id, r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).Select(y => y.Id).FirstOrDefault())),
        ["a sum"] = (q, r) => q.Select(x => new Pair(x.Id, r.Where(y => y.Key == x.Key).Sum(y => y.Value))),
        ["a sum by a null key"] = (q, r) => q.Select(x => new Pair(x.Id, r.Where(y => y.Maybe == x.Maybe).Sum(y => y.Value))),
        ["a count of distinct values"] = (q, r) => q.Select(x => new Pair(x.Id, r.Where(y => y.Key == x.Key).Select(y => y.Value).Distinct().Count())),
        ["groups"] = (q, r) => from x in q from g in r.Where(y => y.Key == x.Key).GroupBy(y => y.Value % 4).Select(g => new { g.Key, N = g.Count() }) select new Pair(x.Id, g.Key * 1000 + g.N),
        ["of a join"] = (q, r) => from x in q from v in r.Where(y => y.Key == x.Key).Join(q, y => y.Key, z => z.Key, (y, z) => new { y.Value, z.Id }).OrderBy(v => v.Value).ThenBy(v => v.Id).Take(4) select new Pair(x.Id, v.Value * 10 + v.Id),
        ["a subquery inside"] = (q, r) => from x in q from y in r.Where(y => y.Key == x.Key && q.Any(z => z.Id == y.Value)).OrderBy(y => y.Id).Take(2) select new Pair(x.Id, y.Id),
    };

    /// <summary>Queries whose ranking is not by the key: filtering first would change them.</summary>
    private static readonly Dictionary<string, Func<IQueryable<Few>, IQueryable<Many>, IQueryable<Pair>>> Whole = new()
    {
        ["a limit, then the condition"] = (q, r) => from x in q from y in r.OrderBy(y => y.Value).ThenBy(y => y.Id).Take(300).Where(y => y.Key == x.Key) select new Pair(x.Id, y.Id),
        ["a skip, then the condition"] = (q, r) => from x in q from y in r.OrderBy(y => y.Value).ThenBy(y => y.Id).Skip(2500).Where(y => y.Key == x.Key) select new Pair(x.Id, y.Id),
    };

    public static TheoryData<string> FilteredShapes => [.. Filtered.Keys];
    public static TheoryData<string> WholeShapes => [.. Whole.Keys];

    [Theory]
    [MemberData(nameof(FilteredShapes))]
    public void The_larger_table_is_filtered_by_the_keys_first(string shape)
    {
        string plan = Same(Outer, Inner, Filtered[shape]);
        Assert.Contains("__semi_key0", plan);
    }

    [Theory]
    [MemberData(nameof(WholeShapes))]
    public void Rows_chosen_before_the_key_are_chosen_from_all(string shape) => Same(Outer, Inner, Whole[shape]);

    [Fact]
    public void A_table_of_about_the_same_size_is_not_filtered()
    {
        // A shape of its own: the plan cache gives a query its plan whatever the sizes of the tables.
        string plan = Same(Outer, Inner[..60], (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderBy(y => y.Value).ThenByDescending(y => y.Id).Take(3) select new Pair(x.Id, y.Value));
        Assert.DoesNotContain("__semi_key", plan);
    }

    [Fact]
    public void Over_no_rows()
    {
        foreach (var query in Filtered.Values.Concat(Whole.Values))
        {
            Same([], Inner, query);
            Same(Outer, [], query);
        }
    }

    /// <summary>Checks the query against LINQ to Objects and returns its logical plan.</summary>
    private static string Same(Few[] few, Many[] many, Func<IQueryable<Few>, IQueryable<Many>, IQueryable<Pair>> query)
    {
        using var left = DataFrame.From<Few>(few);
        using var right = DataFrame.From<Many>(many);
        var overFrames = query(left.AsQueryable<Few>(), right.AsQueryable<Many>());

        Assert.Contains("100% Native Pushdown]", overFrames.Explain());
        Assert.Equal(query(few.AsQueryable(), many.AsQueryable()).ToArray(), overFrames.ToArray());
        return overFrames.ExplainLogicalPlan();
    }
}
