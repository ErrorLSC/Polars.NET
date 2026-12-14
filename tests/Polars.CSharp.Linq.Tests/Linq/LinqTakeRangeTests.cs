#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>Take(range), with either end counted from the first row or from the last, gives the rows LINQ to Objects does.</summary>
public class LinqTakeRangeTests
{
    private record Listed(int Id, int[] Values);

    private static readonly ClashRow[] Rows = [.. Enumerable.Range(0, 7).Select(i => new ClashRow(i, i * 5 % 7, i % 2))];

    private static readonly Index[] Ends = [0, 1, 3, 6, 7, 9, ^0, ^1, ^3, ^6, ^7, ^9];

    [Fact]
    public void Every_pair_of_ends()
    {
        foreach (var start in Ends)
        {
            foreach (var end in Ends)
            {
                Same(Rows, q => q.Take(start..end), $"{start}..{end}");
                Same(Rows[..0], q => q.Take(start..end), $"{start}..{end} of none");
            }
        }
    }

    [Fact]
    public void Between_other_steps()
    {
        Same(Rows, q => q.OrderBy(x => x.B).Take(1..^2).Select(x => x.A), "ordered");
        Same(Rows, q => q.Where(x => x.C == 0).Take(^3..2).OrderByDescending(x => x.A), "filtered");
        Same(Rows, q => q.Take(1..6).Take(^4..^1).Take(..2), "of ranges");
        Same(Rows, q => q.Select(x => x.B).Take(^5..4), "of single values");
    }

    /// <summary>A step that counts from the last row is not one with the step before or after it.</summary>
    [Fact]
    public void Counts_from_either_end_after_each_other()
    {
        Dictionary<string, Func<IQueryable<ClashRow>, int, IQueryable<ClashRow>>> steps = new()
        {
            ["Take"] = (q, n) => q.Take(n), ["Skip"] = (q, n) => q.Skip(n), ["TakeLast"] = (q, n) => q.TakeLast(n), ["SkipLast"] = (q, n) => q.SkipLast(n),
        };
        foreach (var (first, a) in steps)
            foreach (var (second, b) in steps)
                foreach (var (n, m) in ((int, int)[])[(5, 2), (2, 5), (4, 4), (9, 3), (3, 9), (0, 1), (1, 0)])
                    Same(Rows, q => b(a(q, n), m), $"{first}({n}).{second}({m})");
    }

    /// <summary>The same query with another range is another query, also once its plan is cached.</summary>
    [Fact]
    public void A_captured_range_is_read_each_time()
    {
        for (int round = 0; round < 4; round++)
        {
            foreach (var range in (Range[])[1..3, ^2.., 2..^1, ^6..3])
                Same(Rows, q => q.Where(x => x.A >= 0).Take(range), $"{range}, round {round}");
        }
    }

    [Fact]
    public void For_each_row()
    {
        foreach (var range in (Range[])[1..3, 0..2, 1.., ^2.., 1..^1, ^2..^1, ^3..2])
        {
            Same(Rows, q => from x in q from y in q.Where(y => y.C == x.C).OrderBy(y => y.B).Take(range) select new { x.A, Other = y.A }, $"rows {range}");
            Same(Rows, q => q.Select(x => new { x.A, Sum = q.Where(y => y.B <= x.B).OrderBy(y => y.B).Take(range).Sum(y => y.A) }), $"sum {range}");
        }
    }

    [Fact]
    public void Of_a_group_and_a_list()
    {
        Listed[] lists = [new(1, [4, 5, 6, 7]), new(2, [8]), new(3, [])];
        foreach (var range in (Range[])[1..3, 0..2, 1.., 3..1])
        {
            Same(Rows, q => q.GroupBy(x => x.C).Select(g => new { g.Key, Sum = g.OrderBy(x => x.B).Take(range).Sum(x => x.A) }).OrderBy(t => t.Key), $"group {range}");
            Same(lists, q => q.Select(x => new { x.Id, Sum = x.Values.Take(range).Sum() }), $"list {range}");
        }
    }

    /// <summary>From the end of a group there is no plan: refused, never read as another range.</summary>
    [Fact]
    public void From_the_end_of_a_group()
    {
        using var frame = DataFrame.From<ClashRow>(Rows);
        Range range = ^2..;

        Assert.Equal(
            Rows.GroupBy(x => x.C).Select(g => new { g.Key, Sum = g.Take(range).Sum(x => x.A) }).Where(t => t.Sum > 0).OrderBy(t => t.Key).ToArray(),
            frame.AsQueryable<ClashRow>().GroupBy(x => x.C).Select(g => new { g.Key, Sum = g.Take(range).Sum(x => x.A) }).Where(t => t.Sum > 0).OrderBy(t => t.Key).ToArray());
    }

    private static void Same<T, R>(T[] rows, Func<IQueryable<T>, IQueryable<R>> query, string what)
    {
        using var frame = DataFrame.From<T>(rows);
        var overFrame = query(frame.AsQueryable<T>());

        Assert.True(overFrame.Explain().Contains("100% Native Pushdown]"), what + overFrame.Explain());
        Assert.True(query(rows.AsQueryable()).ToArray().SequenceEqual(overFrame.ToArray()), what);
    }
}
