using Polars.CSharp.Linq;
using static Polars.CSharp.Tests.LinqNullRowTests;

namespace Polars.CSharp.Tests;

/// <summary>Zip: the rows of both sequences at each position, as far as the shorter goes; and pairs of single values.</summary>
public class LinqZipTests
{
    [Fact]
    public void Ends_With_The_Shorter_Sequence()
    {
        AssertSame((q, r) => q.Zip(r));
        AssertSame((q, r) => r.Zip(q));
        AssertSame((q, r) => q.Zip(r, (a, b) => new { A = a.Id, B = b.Id }).Count());
        AssertSame((q, r) => q.Zip(new[] { 10, 20 }, (a, n) => new { a.Id, n }));
        AssertSame((q, r) => q.Where(x => x.Id > 99).Zip(r, (x, y) => new { x.Id, y.Name }));
        // A row of nulls is a row.
        AssertSame((q, r) => q.Select(x => x.Opt).Zip(r, (o, y) => new { o, y }));
    }

    [Fact]
    public void The_Selector_Reads_Both_Rows()
    {
        AssertSame((q, r) => q.Zip(r, (a, b) => a.V + b.Id));
        AssertSame((q, r) => q.Zip(r, (a, b) => a.Name + b.Name));
        AssertSame((q, r) => q.Zip(r, (a, b) => new { a.V, S = a.V + b.Id, b.Name }));
        AssertSame((q, r) => q.Zip(r, (a, b) => a));
        AssertSame((q, r) => q.Zip(r, (a, b) => b));
        AssertSame((q, r) => q.Zip(r, (a, b) => new { a, b }));
        AssertSame((q, _) => q.Zip(q.OrderByDescending(x => x.Id), (a, b) => new { a.Id, B = b.Id, D = a.V - b.V }));
        AssertSame((q, r) => q.Select(x => x.V).Zip(r.Select(y => y.Id), (v, i) => v * i));
        AssertSame((q, r) => q.Zip(r, q.Select(x => x.V)));
    }

    [Fact]
    public void Steps_After_A_Zip()
    {
        AssertSame((q, r) => q.Zip(r).Select(t => new { t.First.Name, N = t.Second.Name }));
        AssertSame((q, r) => q.Select(x => x.Opt).Zip(r.Select(y => y.Id)).Where(t => t.Second > 1).Select(t => t.First));
        AssertSame((q, r) => q.Zip(r, (a, b) => new { A = a.Id, B = b.Id }).Where(t => t.A > 1).OrderByDescending(t => t.B));
        AssertSame((q, r) => q.Zip(r, (x, y) => new { x, y }).Where(t => t.y.Name == "a").Select(t => new { t.x.V, t.y }));
        AssertSame((q, r) => q.Zip(r, (x, y) => new { x, y }).GroupBy(t => t.y.Name).Select(g => new { g.Key, S = g.Sum(t => t.x.V) }));
        AssertSame((q, r) => q.OrderBy(x => x.V).ThenBy(x => x.Id).Zip(r, (a, b) => new { a.Id, b.Name }));
    }

    [Fact]
    public void Pairs_Of_Single_Values()
    {
        AssertSame((q, _) => q.Select(x => x.Opt).Zip(q.Select(x => x.V), (o, v) => new { o, v }));
        AssertSame((q, r) => q.Select(x => x.Key).Join(r.Select(y => y.Id), a => a, b => b, (a, b) => new { a, b }));
        AssertSame((q, r) => r.Select(y => y.Id).LeftJoin(q.Select(x => x.Key), a => a, b => b, (a, b) => new { a, b }));
        AssertSame((q, r) => from a in q.Select(x => x.V) from b in r.Select(y => y.Id) where a > b select new { a, b });
        AssertSame((q, r) => from a in q.Select(x => x.V) from b in r.Select(y => y.Id) from c in r.Select(y => y.Name) select new { a, b, c });
    }
}
