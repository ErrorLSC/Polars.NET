using Kaminari.Inazuma;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>Queries whose elements are groups, or hold rows of another query: what the shapes do not tell of them.</summary>
public sealed class GroupTests
{
    private sealed record Maybe(string? Name, int? Age);

    private sealed record Place(string City, int? Zone);

    private static string Text<TKey, T>(IEnumerable<IGrouping<TKey, T>> groups) =>
        string.Join("; ", groups.Select(static g => $"{(object?)g.Key ?? "null"}: {string.Join(", ", g.Select(static x => (object?)x ?? "null"))}"));

    private static void Same<T, TKey, TElement>(T[] rows, Func<IQueryable<T>, IQueryable<IGrouping<TKey, TElement>>> query)
    {
        string expected = Text(query(rows.AsQueryable()));
        foreach (var (threads, batch) in ((int, int)[])[(1, 2), (4, 3), (4, 65536)])
            Assert.Equal(expected, Text(query(rows.AsQuery(new EngineOptions(Threads: threads), batch))));
    }

    [Fact]
    public void ARowOfNullsAlone_IsARow_AndANullElementIsNull()
    {
        Maybe[] rows = [new(null, null), new("a", 1), new(null, 3), new("a", null), new(null, null)];
        Same(rows, static q => q.GroupBy(static x => x.Name));
        Same(rows, static q => q.GroupBy(static x => x.Name, static x => x.Age));
        Same(rows, static q => q.GroupBy(static x => x.Age, static x => x.Name));
        Same(rows, static q => q.GroupBy(static x => x.Age, static x => new Maybe(x.Name, null)));
    }

    [Fact]
    public void KeysOfSeveralParts()
    {
        Maybe[] rows = [new("a", 1), new("b", null), new("a", 1), new("b", 2), new("b", null)];
        Same(rows, static q => q.GroupBy(static x => new ValueTuple<string?, int?>(x.Name, x.Age)));
        Same(rows, static q => q.GroupBy(static x => new Place(x.Name!, x.Age)));
        Same(rows, static q => q.GroupBy(static x => x));
    }

    [Fact]
    public void NoRows_HaveNoGroups() => Assert.Empty(System.Array.Empty<Maybe>().AsQuery().GroupBy(static x => x.Name).ToList());

    [Fact]
    public void ManyGroupsOfManyRows()
    {
        (int Id, int Key)[] rows = [.. Enumerable.Range(0, 50_000).Select(static i => (i, i * 7919 % 977))];
        List<IGrouping<int, int>> groups = rows.Select(static r => new KeyValuePair<int, int>(r.Key, r.Id)).ToArray().AsQuery(new EngineOptions(Threads: 4), 5000).GroupBy(static x => x.Key, static x => x.Value).ToList();
        Assert.Equal(Text(rows.GroupBy(static r => r.Key, static r => r.Id)), Text(groups));
    }

    [Fact]
    public async Task Chunks_AreMadeAsTheRowsAreRead()
    {
        int read = 0;
        Query<int> query = Numbers().AsQuery(new EngineOptions(Threads: 1), 64);
        // One after another, each an array of its own, and given up before the last: not all the rows are read.
        List<int[]> first = [];
        foreach (int[] chunk in query.Chunk(100))
        {
            first.Add(chunk);
            if (first.Count == 3) break;
        }
        Assert.Equal(Enumerable.Range(0, 300).Chunk(100), first);
        Assert.InRange(read, 300, 200_000);

        List<int[]> awaited = [];
        await foreach (int[] chunk in query.Where(static x => x < 250).Take(250).Chunk(100).AsAsyncEnumerable()) awaited.Add(chunk);
        Assert.Equal(Enumerable.Range(0, 250).Chunk(100), awaited);
        Assert.Equal([100, 100, 50], query.Take(250).Chunk(100).Cast<object>().ToList().Select(static chunk => ((int[])chunk).Length));
        Assert.Throws<ArgumentOutOfRangeException>(() => query.Chunk(0).ToList());

        IEnumerable<int> Numbers()
        {
            for (int i = 0; i < 5_000_000; i++)
            {
                read++;
                yield return i;
            }
        }
    }

    [Fact]
    public void AGroup_IsWhatItIsAskedForAs()
    {
        IQueryable<IGrouping<string, Order>> groups = Rows.Orders.AsQuery().GroupBy(static x => x.Region);
        Assert.Equal(Rows.Orders.GroupBy(static x => x.Region).Select(static g => g.Key), groups.Cast<object>().ToList().Select(static g => ((IGrouping<string, Order>)g).Key));
        // Read one after another, and given up before the last.
        foreach (IGrouping<string, Order> group in groups)
        {
            Assert.Equal(Rows.Orders.Where(x => x.Region == group.Key), group);
            break;
        }
        ILookup<string, Order> lookup = groups.SelectMany(static g => g).ToLookup(static x => x.Region);
        Assert.Equal(Rows.Orders.Where(static x => x.Region == "west"), lookup["west"]);
    }
}
