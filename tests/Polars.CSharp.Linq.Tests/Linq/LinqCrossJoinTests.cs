using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>A SelectMany over a sequence of its own that reads no outer row: what its result holds of the sequence.</summary>
public class LinqCrossJoinTests
{
    private record Pair(int X, int Y);

    private static readonly ClashRow[] Rows = [new(1, 2, 3), new(2, 1, 3)];
    private static readonly ClashRow[] Others = [new(5, 1, 1), new(6, 2, 2)];

    /// <summary>The element of a sequence of single values, as a member and as an argument.</summary>
    [Fact]
    public void Single_values()
    {
        Same((q, r) => from x in q from v in r.Select(y => y.C) select new Pair(x.A, v));
        Same((q, r) => from x in q from v in r.Select(y => y.C) select new { x.A, v });
        Same((q, r) => from x in q from v in r.Select(y => y.C) select new { x, v });
        Same((q, r) => from u in q.Select(x => x.A) from v in r.Select(y => y.C) select new Pair(u, v));
        Same((q, r) => from u in q.Select(x => x.A) from y in r select new { u, y.A });
        Same((q, r) => from x in q from v in r.Select(y => y.C) select v + x.A);
        Same((q, r) => from x in q from v in r.Select(y => y.C) select new Pair(x.A * 2, v + x.B));
        Same((q, r) => from x in q from v in r.Select(y => y.C) from w in r.Select(y => y.A) select new Pair(v, w));
        Same((q, r) => from x in q from v in r.Select(y => y.C) where v > 1 orderby x.A descending select new Pair(x.A, v));
    }

    /// <summary>The same of an inner and of a left join.</summary>
    [Fact]
    public void Single_values_joined_by_a_key()
    {
        Same((q, r) => q.Select(x => x.A).Join(r.Select(y => y.B), u => u, v => v, (u, v) => new Pair(u, v)));
        Same((q, r) => q.Select(x => x.A).Join(r, u => u, y => y.B, (u, y) => new Pair(u, y.C)));
        Same((q, r) => q.Join(r.Select(y => y.B), x => x.A, v => v, (x, v) => new { x.C, v }));
        // Without a match the value is its type's default.
        Same((q, r) => q.LeftJoin(r.Select(y => y.B), x => x.B + 1, v => v, (x, v) => new Pair(x.A, v)));
        Same((q, r) => q.LeftJoin(r.Select(y => y.B), x => x.B + 1, v => v, (x, v) => new Pair(x.A, v + 1)));
    }

    /// <summary>The element of the second sequence holds nothing of the first's.</summary>
    [Fact]
    public void A_whole_element_after_another_sequence()
    {
        Same((q, r) => q.SelectMany(x => r.Select(y => new { y.A, N = y.C + 1 }), (x, y) => new { x, y }).SelectMany(p => r.Select(y => new { y, key = new { B = y.A } }), (p, z) => new { p, z }).Select(t => new { t.z, t.p.y.N }));
        Same((q, r) => q.SelectMany(x => r, (x, y) => new { x, y }).SelectMany(p => r.Select(y => new { Only = y.C }), (p, z) => new { p, z }).Select(t => new { t.z, t.p.y }));
        // Nor where a step between let go of the first's element.
        Same((q, r) => q.SelectMany(x => r, (x, y) => new { x, y }).Select(p => new { p.x, N = p.y.C }).SelectMany(p => r.Select(y => new { Only = y.C }), (p, z) => new { p, z }).Select(t => new { t.z, t.p.N }));
    }

    /// <summary>Without a result selector the rows are the sequence's, not the outer ones.</summary>
    [Fact]
    public void Without_a_selector()
    {
        Same((q, r) => q.SelectMany(x => r));
        Same((q, r) => q.SelectMany(x => r.OrderByDescending(y => y.C).Take(1)));
        Same((q, r) => q.SelectMany(x => r).Where(y => y.A > 5).Select(y => y.C));
        Same((q, r) => q.SelectMany(x => r.Select(y => y.C)));
    }

    private static void Same<R>(Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<R>> query)
    {
        using var left = DataFrame.From<ClashRow>(Rows);
        using var right = DataFrame.From<ClashRow>(Others);
        var overFrames = query(left.AsQueryable<ClashRow>(), right.AsQueryable<ClashRow>());

        Assert.Contains("100% Native Pushdown]", overFrames.Explain());
        Assert.Equal(query(Rows.AsQueryable(), Others.AsQueryable()).ToArray(), overFrames.ToArray());
    }
}
