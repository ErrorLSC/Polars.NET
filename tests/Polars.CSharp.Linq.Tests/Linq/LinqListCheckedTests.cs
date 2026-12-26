#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A list's Sum of int and long items is checked as .NET's is, by its total (SEMANTICS.md, Checked sums); an index below 0
/// names no item, and Last() is the item at the length less one.
/// </summary>
public class LinqListCheckedTests
{
    private record Bag(int Id, int[] Ints, long[] Longs);

    private static readonly Bag[] Rows = [new(0, [1, 2, 3], [5, 6]), new(1, [int.MaxValue, 1, -1], [long.MaxValue, 1, -1]), new(2, [], [])];

    [Fact]
    public void A_sum_is_its_total_whatever_the_sums_on_the_way()
    {
        using var frame = DataFrame.From(Rows);
        Assert.Equal([6, int.MaxValue, 0], frame.AsQueryable<Bag>().OrderBy(x => x.Id).Select(x => x.Ints.Sum()).ToList());
        Assert.Equal([11L, long.MaxValue, 0L], frame.AsQueryable<Bag>().OrderBy(x => x.Id).Select(x => x.Longs.Sum()).ToList());
    }

    [Fact]
    public void A_sum_past_its_type_fails()
    {
        Bag[] rows = [new(0, [1], [1]), new(1, [int.MaxValue, 1], [long.MinValue, -1])];
        using var frame = DataFrame.From(rows);
        Assert.Throws<OverflowException>(() => frame.AsQueryable<Bag>().Select(x => x.Ints.Sum()).ToList());
        Assert.Throws<OverflowException>(() => frame.AsQueryable<Bag>().Select(x => x.Longs.Sum()).ToList());
        // Not on rows a filter leaves out.
        Assert.Equal([1], frame.AsQueryable<Bag>().Where(x => x.Id == 0).Select(x => x.Ints.Sum()).ToList());
    }

    private record Opt(int Id, int?[] Items, double[] Reals);

    private static readonly Opt[] Opts =
    [
        new(0, [3, null, 1, 3, null, 2], [1.5, double.NaN, -0.0, 0.0, double.NaN, -2]), new(1, [null], [double.NaN]), new(2, [], []), new(3, [5, 5, 4, null, 9, 4], [0.0, -0.0, 7]),
    ];

    private static string Text<T>(IEnumerable<IEnumerable<T>> lists) => string.Join(" ; ", lists.Select(static l => string.Join(",", l.Select(static v => v?.ToString() ?? "null"))));

    /// <summary>Lists made of a list's items, with nulls and repeats among them: what LINQ to Objects makes of them.</summary>
    [Fact]
    public void Lists_of_a_lists_items_are_those_of_LINQ_to_Objects()
    {
        using var frame = DataFrame.From(Opts);
        IQueryable<Opt> rows = frame.AsQueryable<Opt>().OrderBy(x => x.Id);
        Assert.Equal(Text(Opts.Select(x => x.Items.Order())), Text(rows.Select(x => x.Items.Order().ToArray()).ToList()));
        Assert.Equal(Text(Opts.Select(x => x.Items.OrderDescending())), Text(rows.Select(x => x.Items.OrderDescending().ToArray()).ToList()));
        Assert.Equal(Text(Opts.Select(x => x.Items.Distinct())), Text(rows.Select(x => x.Items.Distinct().ToArray()).ToList()));
        Assert.Equal(Text(Opts.Select(x => x.Items.Reverse())), Text(rows.Select(x => x.Items.Reverse().ToArray()).ToList()));
        // A count below 0 is none.
        Assert.Equal(Text(Opts.Select(x => x.Items.Take(x.Id - 1))), Text(rows.Select(x => x.Items.Take(x.Id - 1).ToArray()).ToList()));
        Assert.Equal(Text(Opts.Select(x => x.Items.TakeLast(x.Id - 1))), Text(rows.Select(x => x.Items.TakeLast(x.Id - 1).ToArray()).ToList()));
        Assert.Equal(Text(Opts.Select(x => x.Items.Skip(x.Id - 1))), Text(rows.Select(x => x.Items.Skip(x.Id - 1).ToArray()).ToList()));
    }

    [Fact]
    public void An_index_below_zero_names_no_item()
    {
        using var frame = DataFrame.From(Rows);
        Assert.Equal([null, int.MaxValue, null], frame.AsQueryable<Bag>().OrderBy(x => x.Id).Select(x => (int?)x.Ints[x.Id - 1]).ToList());
        Assert.Equal([3, -1, -9], frame.AsQueryable<Bag>().OrderBy(x => x.Id).Select(x => x.Ints.Length > 0 ? x.Ints.Last() : -9).ToList());
    }
}
