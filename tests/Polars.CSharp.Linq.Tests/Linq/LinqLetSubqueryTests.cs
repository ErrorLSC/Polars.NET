using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// A <c>let</c> that asks another query: it keeps the rows it extends, and answers from the data of each run, though the
/// plan of a query seen before is taken from the cache.
/// </summary>
public class LinqLetSubqueryTests
{
    private record Item(string Key, int Size);
    private record Price(string Key, int Amount);
    private record Flag(string Key, string Set);
    private record Answer(string Key, bool Is);

    private static readonly Item[] Items = [new("x", 1), new("y", 2), new("z", 3)];
    private static readonly Price[] Prices = [new("x", 5), new("y", 6)];

    public static TheoryData<string> Shapes => [.. Queries.Keys];

    private static readonly Dictionary<string, Func<IQueryable<Item>, IQueryable<Price>, IQueryable<string>, IQueryable<Answer>>> Queries = new()
    {
        ["one table"] = (items, _, keys) =>
            from i in items let isSet = keys.Contains(i.Key) orderby i.Key select new Answer(i.Key, isSet),
        ["one table, or a condition"] = (items, _, keys) =>
            from i in items let isSet = i.Size == 3 || keys.Contains(i.Key) orderby i.Key select new Answer(i.Key, isSet),
        ["inner join"] = (items, prices, keys) =>
            from i in items join p in prices on i.Key equals p.Key let isSet = keys.Contains(i.Key) orderby p.Amount select new Answer(i.Key, isSet),
        ["left join"] = (items, prices, keys) =>
            from i in items
            join p in prices on i.Key equals p.Key into found
            from p in found.DefaultIfEmpty()
            let isSet = p == null || keys.Contains(i.Key)
            orderby i.Key
            select new Answer(i.Key, isSet),
        ["any"] = (items, prices, keys) =>
            from i in items join p in prices on i.Key equals p.Key let isSet = keys.Any(k => k == i.Key) orderby i.Key select new Answer(i.Key, isSet),
        ["count"] = (items, prices, keys) =>
            from i in items join p in prices on i.Key equals p.Key let count = keys.Count() orderby i.Key select new Answer(i.Key, count > i.Size),
        ["two lets"] = (items, _, keys) =>
            from i in items let isSet = keys.Contains(i.Key) let isBig = i.Size > 1 && !isSet orderby i.Size descending select new Answer(i.Key, isBig),
        ["where"] = (items, _, keys) =>
            from i in items let isSet = keys.Contains(i.Key) where isSet || i.Size == 2 orderby i.Key select new Answer(i.Key, isSet),
    };

    [Theory]
    [MemberData(nameof(Shapes))]
    public void Every_run_answers_from_its_own_data(string shape)
    {
        var query = Queries[shape];
        // A plan is cached on its second sighting: the same data thrice, then others.
        foreach (string[] set in (string[][])[[], [], [], ["x"], ["y", "z"], ["x", "y", "z"], [], ["x"]])
        {
            Flag[] flags = [.. Items.Select(i => new Flag(i.Key, set.Contains(i.Key) ? "Y" : null))];
            Answer[] expected = [.. query(Items.AsQueryable(), Prices.AsQueryable(), Keys(flags.AsQueryable()))];

            using var items = DataFrame.From<Item>(Items);
            using var prices = DataFrame.From<Price>(Prices);
            using var flagged = DataFrame.From<Flag>(flags);
            var overFrames = query(items.AsQueryable<Item>(), prices.AsQueryable<Price>(), Keys(flagged.AsQueryable<Flag>()));

            Assert.Contains("100% Native Pushdown]", overFrames.Explain());
            Assert.Equal(expected, overFrames.ToArray());
            Assert.Equal(expected, query(Items.AsPolarsQueryable(), Prices.AsPolarsQueryable(), Keys(flags.AsPolarsQueryable())).ToArray());
        }

        static IQueryable<string> Keys(IQueryable<Flag> flags) => flags.Where(f => f.Set == "Y").Select(f => f.Key);
    }

    private record Reading(string Key, double Value);

    [Theory]
    [InlineData(QuantileMethod.Nearest, 3.0)]
    [InlineData(QuantileMethod.Lower, 3.0)]
    [InlineData(QuantileMethod.Higher, 10.0)]
    [InlineData(QuantileMethod.Midpoint, 6.5)]
    [InlineData(QuantileMethod.Linear, 4.4)]
    public void A_quantile_over_a_window_is_taken_by_the_method_asked_for(QuantileMethod method, double expected)
    {
        using var df = DataFrame.From<Reading>([new("a", 1), new("a", 2), new("a", 3), new("a", 10), new("b", 7)]);
        var readings = df.AsQueryable<Reading>();

        double?[] windows = [.. readings.OrderBy(r => r.Value).Select(r => new { r.Key, Q = r.Value.Quantile(0.7333333333333333, method).Over(r.Key) }).Where(r => r.Key == "a").Select(r => r.Q)];
        double? group = readings.GroupBy(r => r.Key).Select(g => new { g.Key, Q = g.Select(r => r.Value).Quantile(0.7333333333333333, method) }).Single(g => g.Key == "a").Q;

        Assert.Equal(4, windows.Length);
        Assert.All(windows, q => Assert.Equal(expected, q!.Value, 1e-9));
        Assert.Equal(expected, group!.Value, 1e-9);
    }
}
