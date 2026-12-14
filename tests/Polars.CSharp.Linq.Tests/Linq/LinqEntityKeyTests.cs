using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Keys that hold an entity or another object beside single values (<c>group x by new { customer, x.Date.Year }</c>), compared with
/// LINQ to Objects.
/// </summary>
public class LinqEntityKeyTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private record Y(int Id, string Name);

    private static readonly X[] Rows =
    [
        new(1, 1, "a", 5, 1.5, null, E.B, 'q', [1, 2]), new(2, 2, "b", 3, double.NaN, null, E.C, 'a', []), new(3, 1, "b", 5, 0.5, null, E.A, 'b', [3]),
        new(4, 3, "c", 9, 2, 7, E.A, 'c', [4, 4]), new(5, 2, "b", 1, -1, 4, E.C, 'z', [5]), new(6, 1, "a", 2, double.NaN, 2, E.C, 'a', [1]),
        new(7, 4, "d", 8, double.NaN, null, E.B, 'd', []), new(8, 4, "e", 8, double.NaN, null, E.A, 'e', [9, 8, 7]),
    ];

    private static readonly Y[] Names = [new(1, "one"), new(2, "two"), new(3, "three"), new(4, "four"), new(5, "five")];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        X x => $"X{x.Id}",
        ITuple t => $"({string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        _ when value.GetType().Name.Contains("AnonymousType") => $"{{{string.Join(",", value.GetType().GetProperties().Select(p => $"{p.Name}={Text(p.GetValue(value))}"))}}}",
        _ => value.ToString(),
    };

    public static string Own(int a, int b) => $"{a}-{b}";

    private static void Same(Func<IQueryable<X>, IQueryable<Y>, object> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        string expected = Text(query(Rows.AsQueryable(), Names.AsQueryable())), actual = Text(query(rows.AsQueryable<X>(), names.AsQueryable<Y>()));
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    /// <summary>Two entities, or an entity and a value, may have members of one name.</summary>
    [Fact]
    public void Steps_read_the_entity_of_the_key()
    {
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g orderby g.Key.k.Id, g.Key.N select new { g.Key.k.Name, g.Key.N, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, P = x.V % 2 } into g orderby g.Key.k.Id, g.Key.P select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, P = x.V % 2 } into g select new { g.Key.P, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, P = x.V % 2 } into g select g.Key);
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, P = x.V % 2 } into g select g.Key.k);
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, P = x.V % 2 } into g where g.Key.k.Name != "one" && g.Count() > 0 select new { g.Key.k, g.Key.P, s = g.Sum(z => z.V) });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, Name = x.N } into g orderby g.Key.k.Name, g.Key.Name select new { A = g.Key.k.Name, B = g.Key.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, Name = x.N, Id = x.V } into g orderby g.Key.Id, g.Key.k.Id, g.Key.Name select new { g.Key, g.Key.Id, KId = g.Key.k.Id });
        Same((q, y) => from x in q join k in y on x.K equals k.Id join j in y on x.V equals j.Id group x by new { k, j } into g orderby g.Key.k.Id, g.Key.j.Id select new { A = g.Key.k.Name, B = g.Key.j.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x.V by new { k, x.N } into g orderby g.Key.k.Id, g.Key.N select new { g.Key.k.Name, g.Key.N, n = g.Sum(), m = g.Max() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group new { x, k } by new { k, x.N } into g orderby g.Key.k.Id, g.Key.N select new { g.Key.k.Name, g.Key.N, n = g.Sum(z => z.x.V) });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g let n = g.Count() where n > 1 orderby n, g.Key.k.Name select new { g.Key.k, n });
        Same((q, y) => q.Select(x => new { x.Id, x.K, x.V }).GroupBy(p => new { p, M = p.V % 2 }).OrderBy(g => g.Key.p.Id).Select(g => new { g.Key.p.V, g.Key.M, n = g.Count() }));
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g orderby g.Key.k.Id, g.Key.N select new { g.Key.k.Name, S = Own(g.Key.k.Id, g.Count()) });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g orderby g.Key.k.Id, g.Key.N select new { L = g.Select(z => z.Id).ToList(), F = g.OrderBy(z => z.V).First().Id, g.Key.k.Id });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g let n = g.Count() let m = g.Max(z => z.V) where n > 0 && g.Key.k.Id > 1 orderby m, g.Key.N select new { g.Key, n, m });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, A = new { x.N, B = new { x.V } } } into g orderby g.Key.k.Id, g.Key.A.N, g.Key.A.B.V select new { g.Key.A.B.V, g.Key.A, g.Key.k });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.E, x.C, x.O, x.D } into g orderby g.Key.k.Id, g.Key.C select new { g.Key.E, g.Key.C, g.Key.O, g.Key.D, n = g.Count() });
    }

    [Fact]
    public void The_key_in_method_syntax()
    {
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g orderby g.Count() descending, g.Key.k.Id, g.Key.N select new { g.Key.k.Name, n = g.Count() }).Take(2));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).OrderByDescending(g => g.Count()).ThenBy(g => g.Key.k.Id).ThenBy(g => g.Key.N).Take(2).Select(g => new { g.Key.k.Name, n = g.Count() }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g select new { g.Key, n = g.Count() } into r where r.Key.k.Id > 1 orderby r.n, r.Key.k.Name, r.Key.N select new { r.Key.k.Name, r.n }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).Count());
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).Count(g => g.Key.k.Id > 1));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).Max(g => g.Key.k.Id * 10 + g.Count()));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => new { p.k, p.x.N }, (key, ps) => new { key.k.Name, key.N, n = ps.Count() }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => new { p.k, p.x.N }, p => p.x.V, (key, ps) => new { key.k, key.N, n = ps.Sum() }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => new { p.k, p.x.N }, (key, ps) => new { key, n = ps.Count() }).OrderBy(p => p.key.k.Id).ThenBy(p => p.key.N));
        Same((q, y) => y.GroupBy(k => new { k, L = k.Name.Length }).OrderBy(g => g.Key.k.Id).Select(g => new { g.Key.k, g.Key.L }));
        Same((q, y) => y.GroupBy(k => new { A = new { k.Id, k.Name }, L = k.Name.Length }).OrderBy(g => g.Key.A.Id).Select(g => new { g.Key.A.Name, g.Key.L }));
        Same((q, y) => y.GroupBy(k => new { A = new { k.Id, k.Name }, L = k.Name.Length }).OrderBy(g => g.Key.A.Id).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => y.GroupBy(k => ValueTuple.Create(k, k.Name.Length)).OrderBy(g => g.Key.Item1.Id).Select(g => new { g.Key.Item1.Name, n = g.Count() }));
        Same((q, y) => y.GroupBy(k => ValueTuple.Create(k, k.Name.Length)).OrderBy(g => g.Key.Item1.Id).Select(g => g.Key));
        Same((q, y) => y.Select(j => new { j.Id, n = (from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g where g.Key.k.Id == j.Id select g.Key.N).Count() }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { x, k }).DistinctBy(p => new { p.k, p.x.N }).Select(p => p.x.Id));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).Where((g, i) => i > 1).Select(g => g.Key.k.Name));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).Select((g, i) => new { g.Key.k.Name, i }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).DistinctBy(g => g.Key.k).Select(g => g.Key.N));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by new { k, x.N }).DistinctBy(g => g.Key.k.Id).Select(g => g.Key.N));
    }

    [Fact]
    public void Rows_of_the_groups_beside_such_a_key()
    {
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g from p in g where p.V == g.Max(z => z.V) orderby p.Id select new { g.Key.k.Name, p.Id });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by new { k, x.N } into g from p in g orderby p.Id select new { g.Key, p.Id, n = g.Count() });
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => new { p.k, p.x.N }).SelectMany(g => g.OrderByDescending(p => p.x.V).Take(1), (g, p) => new { g.Key.k.Name, p.x.Id }));
    }
}
