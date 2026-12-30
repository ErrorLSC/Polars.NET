using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record AsOfProbe(int Id, string K, long At);
public record AsOfChange(string K, long At, long Value);
public record struct AsOfStep(string K, long At, long Value);
public record AsOfMaybe(int Id, long? At);

/// <summary>
/// An as-of join reads no order into its sides: each outer row, in the outer's order, meets the nearest inner row of
/// its group by key, however either side happens to be ordered.
/// </summary>
public class LinqAsOfOrderTests
{
    // The minimal case from QMS: the inner in falling key order, matched forward by group.
    [Fact]
    public void Forward_By_Group_Over_An_Inner_In_Falling_Order()
    {
        AsOfProbe[] items = [new(0, "a", 0)];
        AsOfChange[] changes = [new("a", 3, 30), new("a", 1, 31)];

        var rows = items.AsPolarsQueryable()
            .JoinAsOf(changes, i => i.At, c => c.At, i => i.K, c => c.K, (i, c) => new { i.Id, Value = c == null ? -1 : c.Value }, strategy: AsofStrategy.Forward)
            .ToList();

        Assert.Equal([new { Id = 0, Value = 31L }], rows);
    }

    // An inner struct that is not there is its default, as in a LeftJoin; and a join behind another names its columns apart.
    [Fact]
    public void A_Missing_Struct_Is_Its_Default_And_Joins_Follow_Each_Other()
    {
        AsOfProbe[] items = [new(1, "a", 5), new(2, "b", 5)];
        AsOfStep[] changes = [new("a", 3, 30), new("a", 7, 31)];

        var rows = items.AsPolarsQueryable()
            .JoinAsOf(changes, i => i.At, c => c.At, i => i.K, c => c.K, (i, c) => new { i.Id, i.At, i.K, Before = c.Value })
            .JoinAsOf(changes, p => p.At, c => c.At, p => p.K, c => c.K, (p, c) => new { p.Id, p.Before, Behind = c.Value }, strategy: AsofStrategy.Forward)
            .ToList();

        Assert.Equal([new { Id = 1, Before = 30L, Behind = 31L }, new { Id = 2, Before = 0L, Behind = 0L }], rows);
    }

    public static TheoryData<AsofStrategy, bool> Cases()
    {
        TheoryData<AsofStrategy, bool> data = [];
        foreach (var strategy in (AsofStrategy[])[AsofStrategy.Backward, AsofStrategy.Forward, AsofStrategy.Nearest])
        {
            data.Add(strategy, true);
            data.Add(strategy, false);
        }
        return data;
    }

    // Shuffled sides against LINQ to Objects. Outer keys are even and inner keys 4n + 1, distinct within a group: no
    // two inner keys lie equally far from an outer one, so every match is one row.
    [Theory]
    [MemberData(nameof(Cases))]
    public void Shuffled_Sides_Match_As_Sorted_Ones(AsofStrategy strategy, bool byGroup)
    {
        var random = new Random(20261219);
        for (var round = 0; round < 40; round++)
        {
            string[] groups = ["a", "b", "c"];
            var outer = Enumerable.Range(0, random.Next(1, 12))
                .Select(i => new AsOfProbe(i, groups[random.Next(groups.Length)], 2L * random.Next(0, 40)))
                .ToArray();
            var inner = groups
                .SelectMany(g => Enumerable.Range(0, 20).Select(n => 1L + 4 * n).Where(_ => random.Next(4) == 0).Select(at => new AsOfChange(g, at, at * 10 + g[0])))
                .OrderBy(_ => random.Next())
                .ToArray();
            if (!byGroup)
                inner = [.. inner.DistinctBy(c => c.At)];

            var query = byGroup
                ? outer.AsPolarsQueryable().JoinAsOf(inner, o => o.At, c => c.At, o => o.K, c => c.K, (o, c) => new { o.Id, Value = c == null ? -1 : c.Value }, strategy: strategy)
                : outer.AsPolarsQueryable().JoinAsOf(inner, o => o.At, c => c.At, (o, c) => new { o.Id, Value = c == null ? -1 : c.Value }, strategy: strategy);
            Assert.Contains("100% Native Pushdown", query.Explain());

            var expected = outer.Select(o => new { o.Id, Value = Match(o, inner.Where(c => !byGroup || c.K == o.K), strategy)?.Value ?? -1 }).ToList();
            Assert.Equal(expected, query.ToList());
        }

        static AsOfChange Match(AsOfProbe o, IEnumerable<AsOfChange> candidates, AsofStrategy strategy) => strategy switch
        {
            AsofStrategy.Backward => candidates.Where(c => c.At <= o.At).MaxBy(c => c.At),
            AsofStrategy.Forward => candidates.Where(c => c.At >= o.At).MinBy(c => c.At),
            _ => candidates.MinBy(c => Math.Abs(c.At - o.At)),
        };
    }

    // An aggregate reads no order of the join's rows, yet the matches still need the sorted sides.
    [Fact]
    public void A_Sum_Over_The_Join_Matches_As_Sorted_Sides()
    {
        AsOfProbe[] items = [new(0, "a", 4), new(1, "a", 0), new(2, "b", 8)];
        AsOfChange[] changes = [new("a", 5, 50), new("b", 9, 90), new("a", 1, 10), new("b", 3, 30)];

        var sum = items.AsPolarsQueryable()
            .JoinAsOf(changes, i => i.At, c => c.At, i => i.K, c => c.K, (i, c) => c == null ? 0 : c.Value, strategy: AsofStrategy.Forward)
            .Sum();

        Assert.Equal(50 + 10 + 90, sum);
    }

    // A null key on either side matches nothing, wherever it stands.
    [Theory]
    [InlineData(AsofStrategy.Backward)]
    [InlineData(AsofStrategy.Forward)]
    [InlineData(AsofStrategy.Nearest)]
    public void Null_Keys_Match_Nothing_In_Any_Order(AsofStrategy strategy)
    {
        AsOfMaybe[] outer = [new(0, 6), new(1, null), new(2, 2), new(3, 10)];
        AsOfMaybe[] inner = [new(10, 8), new(11, null), new(12, 1), new(13, null), new(14, 5)];

        var rows = outer.AsPolarsQueryable()
            .JoinAsOf(inner, o => o.At, c => c.At, (o, c) => new { o.Id, Match = c == null ? -1 : c.Id }, strategy: strategy)
            .ToList();

        int[] expected = strategy switch
        {
            AsofStrategy.Backward => [14, -1, 12, 10],
            AsofStrategy.Forward => [10, -1, 14, -1],
            _ => [14, -1, 12, 10],
        };
        Assert.Equal(expected.Select((m, id) => new { Id = id, Match = m }), rows);
    }

    // The group and the key of the matched row can be read, as its other members can.
    [Fact]
    public void The_Matched_Row_Has_Its_Group_And_Key()
    {
        AsOfProbe[] items = [new(0, "a", 5), new(1, "b", 5), new(2, "c", 5)];
        AsOfChange[] changes = [new("b", 4, 40), new("a", 7, 70), new("a", 1, 10)];

        var rows = items.AsPolarsQueryable()
            .JoinAsOf(changes, i => i.At, c => c.At, i => i.K, c => c.K, (i, c) => new { i.Id, Group = c == null ? "none" : c.K, At = c == null ? -1 : c.At })
            .ToList();

        Assert.Equal([new { Id = 0, Group = "a", At = 1L }, new { Id = 1, Group = "b", At = 4L }, new { Id = 2, Group = "none", At = -1L }], rows);
    }

    // Of equal inner keys, backward meets the last as they came and forward the first, as over sorted sides before.
    [Theory]
    [InlineData(AsofStrategy.Backward, 2L)]
    [InlineData(AsofStrategy.Forward, 3L)]
    public void Equal_Inner_Keys_Keep_Their_Order(AsofStrategy strategy, long expected)
    {
        AsOfProbe[] items = [new(0, "a", 5)];
        AsOfChange[] changes = [new("a", 7, 3), new("a", 7, 4), new("a", 1, 1), new("a", 1, 2)];

        var values = items.AsPolarsQueryable()
            .JoinAsOf(changes, i => i.At, c => c.At, i => i.K, c => c.K, (i, c) => c.Value, strategy: strategy)
            .ToList();

        Assert.Equal([expected], values);
    }

    // Sides larger than the engine's batches, shuffled: the sorts and the outer's order hold across them.
    [Theory]
    [InlineData(AsofStrategy.Backward)]
    [InlineData(AsofStrategy.Forward)]
    [InlineData(AsofStrategy.Nearest)]
    public void Large_Shuffled_Sides_By_Group(AsofStrategy strategy)
    {
        const int rows = 200_000;
        var random = new Random(2026);
        string[] groups = [.. Enumerable.Range(0, 50).Select(g => $"g{g}")];
        var outer = Enumerable.Range(0, rows).Select(i => new AsOfProbe(i, groups[random.Next(groups.Length)], 2L * random.Next(0, 8_200))).ToArray();
        var inner = Enumerable.Range(0, rows)
            .Select(i => new AsOfChange(groups[i % groups.Length], 1L + 4 * (i / groups.Length), i))
            .OrderBy(_ => random.Next())
            .ToArray();

        var byGroup = inner.GroupBy(c => c.K).ToDictionary(g => g.Key, g => g.OrderBy(c => c.At).ToArray());
        var expected = outer.Select(o => new { o.Id, Value = Match(o, byGroup[o.K], strategy) }).ToList();

        var query = outer.AsPolarsQueryable()
            .JoinAsOf(inner, o => o.At, c => c.At, o => o.K, c => c.K, (o, c) => new { o.Id, Value = c == null ? -1 : c.Value }, strategy: strategy);
        Assert.Contains("100% Native Pushdown", query.Explain());
        Assert.Equal(expected, query.ToList());

        var sum = outer.AsPolarsQueryable()
            .JoinAsOf(inner, o => o.At, c => c.At, o => o.K, c => c.K, (o, c) => c == null ? -1L : c.Value, strategy: strategy)
            .Sum();
        Assert.Equal(expected.Sum(e => e.Value), sum);

        static long Match(AsOfProbe o, AsOfChange[] sorted, AsofStrategy strategy)
        {
            var (lo, hi) = (0, sorted.Length);
            while (lo < hi)
            {
                var mid = (lo + hi) / 2;
                if (sorted[mid].At < o.At) lo = mid + 1; else hi = mid;
            }
            // Keys are odd and the outer's even: sorted[lo] is the first after, sorted[lo - 1] the last before.
            long? before = lo > 0 ? sorted[lo - 1].At : null, after = lo < sorted.Length ? sorted[lo].At : null;
            var pick = strategy switch
            {
                AsofStrategy.Backward => before is null ? -1 : lo - 1,
                AsofStrategy.Forward => after is null ? -1 : lo,
                _ => before is null ? (after is null ? -1 : lo) : after is null ? lo - 1 : (o.At - before <= after - o.At ? lo - 1 : lo),
            };
            return pick < 0 ? -1 : sorted[pick].Value;
        }
    }
}
