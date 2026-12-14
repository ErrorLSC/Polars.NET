using Polars.CSharp.Linq;
using static Polars.CSharp.Tests.LinqNullRowTests;

namespace Polars.CSharp.Tests;

/// <summary>
/// What the selectors of a GroupBy read: the whole key or a member of it, the element a condition finds, and the elements an
/// element selector makes, also under grouping sets.
/// </summary>
public class LinqGroupSelectorTests
{
    [Fact]
    public void Whole_Composite_Keys_Beside_Other_Values()
    {
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt, x.Name }).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt }).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt }).Select(g => new { g.Key.Opt, g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { W = x.V % 3 }).Select(g => new { g.Key, N = g.Sum(x => x.V * g.Key.W) }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Key, x.Name }, (k, g) => new { k.Name, k, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt }, (k, g) => new { k, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Key, x.Name }, x => x.V, (k, g) => new { Name = g.Sum(), k }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Key, x.Name }).Select(g => ValueTuple.Create(g.Key, g.Count())));
        AssertSame((q, _) => q.GroupBy(x => ValueTuple.Create(x.Key, x.Name)).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => Tuple.Create(x.Key, x.Name)).Select(g => new { g.Key, g.Key.Item2, N = g.Count() }));
        AssertSame((q, _) => from x in q group x by new { A = x.Key / 2, x.Name } into g where g.Count() > 0 select new { g.Key, M = g.Max(x => x.Opt) });
    }

    [Fact]
    public void Whole_Composite_Keys_Are_Read_By_Later_Steps()
    {
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt, x.Name }).Select(g => new { g.Key, N = g.Count() }).Distinct().Where(t => t.Key.Name != "c").Select(t => new { t.Key.Opt, t.Key, t.N }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt, x.Name }).Select(g => new { g.Key, N = g.Count() }).Take(5).OrderByDescending(t => t.Key.Name).ThenBy(t => t.Key.Opt).Select(t => t.Key));
        AssertSame((q, r) => q.GroupBy(x => new { x.Key, x.Name }).Select(g => new { g.Key, N = g.Count() }).Join(r, t => t.Key.Key, y => y.Id, (t, y) => new { t.Key, y.Id }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Key, x.Name }).Select(g => new { g.Key, N = g.Count() }).GroupBy(t => t.Key.Name).Select(g => new { g.Key, S = g.Sum(t => t.N) }));
    }

    [Fact]
    public void Members_Of_The_Key()
    {
        AssertSame((q, _) => q.GroupBy(x => new { Key = x.V, V = x.Key }, (k, g) => new { k.Key, k.V, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { Key = x.V, V = x.Key }, x => x.Id, (k, g) => new { k.Key, k.V, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { A = x.Key }, (k, g) => new { k.A, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => x.Name, (k, g) => new { L = k.Length, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g.Key, L = g.Key.Length + 1, U = g.Key.ToUpper(), N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new DateTime(2020, x.Key, 1)).Select(g => new { g.Key.Month, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new DateTime(2020, x.Key, 1)).Select(g => g.Key.Month));
        AssertSame((q, _) => q.GroupBy(x => new { D = new DateTime(2020, x.Key, 1), x.Name }, x => x.V, (k, g) => new { k.D.Month, k.Name, S = g.Sum() }));
    }

    [Fact]
    public void The_Element_A_Condition_Finds()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.FirstOrDefault(x => x.V > 15)));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.Last(x => x.V < 100)));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { g.Key, F = g.First(x => x.V < 10 || x.V == 20).Id }));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { g.Key, F = g.FirstOrDefault(x => x.V > 15) }));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { g.Key, F = g.OrderBy(x => x.V).FirstOrDefault(x => x.V > 5) }));
        AssertSame((q, _) => q.GroupBy(x => x.Key, (k, g) => new { k, F = g.First(x => x.V < 100).Id }));
        // No element: the default of its type.
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { g.Key, F = g.Select(x => x.V).FirstOrDefault(v => v > 15) }));
        AssertSame((q, _) => q.GroupBy(x => x.Key, x => x.V).Select(g => g.LastOrDefault(v => v > 15)));
        AssertSame((q, _) => q.GroupBy(x => x.Key, x => x.Opt).Select(g => new { g.Key, F = g.FirstOrDefault(v => v > 1) }));
        // Elements that are conditions themselves.
        AssertSame((q, _) => q.GroupBy(x => x.Key, x => x.V == 20).Select(g => new { g.Key, F = g.FirstOrDefault(v => !v) }));
    }

    /// <summary>Grouping sets have no LINQ to Objects: the elements written out in the aggregates are the comparison.</summary>
    [Fact]
    public void Grouping_Sets_Over_Selected_Elements()
    {
        using var frame = DataFrame.From<NrRow>(Rows);
        var rows = frame.AsQueryable<NrRow>();
        var plain = rows.GroupBy(x => new { K = (int?)x.Key, x.Name });
        var doubled = rows.GroupBy(x => new { K = (int?)x.Key, x.Name }, x => new { V = x.V * 2 });
        var values = rows.GroupBy(x => new { K = (int?)x.Key, x.Name }, x => x.V * 2);

        var rollUp = Text(plain.RollUp((k, g) => new { k.K, k.Name, S = g.Sum(x => x.V * 2) }));
        Assert.Contains("{null,null,118}", rollUp);
        Assert.Equal(rollUp, Text(doubled.RollUp((k, g) => new { k.K, k.Name, S = g.Sum(t => t.V) })));
        Assert.Equal(rollUp, Text(doubled.RollUp(g => new { g.Key.K, g.Key.Name, S = g.Sum(t => t.V) })));
        Assert.Equal(rollUp, Text(doubled.RollUp().Select(g => new { g.Key.K, g.Key.Name, S = g.Sum(t => t.V) })));
        Assert.Equal(rollUp, Text(values.RollUp((k, g) => new { k.K, k.Name, S = g.Sum() })));

        Assert.Equal(
            Text(plain.Cube().Select(g => new { g.Key.K, I = g.Key.GroupingId(), S = g.Max(x => x.V * 2), N = g.Count() })),
            Text(doubled.Cube().Select(g => new { g.Key.K, I = g.Key.GroupingId(), S = g.Max(t => t.V), N = g.Count() })));
        Assert.Equal(
            Text(plain.GroupingSets(k => k.K, k => k.Name).Select(g => new { g.Key.K, g.Key.Name, S = g.Sum(x => x.V * 2) })),
            Text(doubled.GroupingSets(k => k.K, k => k.Name).Select(g => new { g.Key.K, g.Key.Name, S = g.Sum(t => t.V) })));

        var refusal = Assert.ThrowsAny<Exception>(() => Text(doubled.RollUp((k, g) => new { k.K, g })));
        Assert.Contains("Pushdown", refusal.GetType().Name);
    }
}
