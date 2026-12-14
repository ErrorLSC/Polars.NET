using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// The rows of each group with the clauses after them (<c>from g in groups from x in g where x.V == g.Max(z => z.V) ..</c>), which read the
/// row, the group's key and its aggregates, compared with LINQ to Objects.
/// </summary>
public class LinqGroupRowClauseTests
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

    private static void Same(Func<IQueryable<X>, IQueryable<Y>, object> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        string expected = Text(query(Rows.AsQueryable(), Names.AsQueryable())), actual = Text(query(rows.AsQueryable<X>(), names.AsQueryable<Y>()));
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    public static string Own(int a, int b) => $"{a}-{b}";

    private static void Refused(Func<IQueryable<X>, object> query)
    {
        using var rows = DataFrame.From<X>(Rows);
        Assert.Throws<PolarsPushdownException>(() => Text(query(rows.AsQueryable<X>())));
    }

    [Fact]
    public void Clauses_read_the_row_and_its_group()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V > g.Average(z => z.V) select x.Id));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == 5 select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g orderby x.Id select new { g.Key, x.Id, n = g.Count() }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g orderby g.Count() descending, x.Id select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g orderby g.Sum(z => z.V) descending, x.V, x.Id descending select x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g let d = g.Max(z => z.V) - x.V where d > 0 orderby d, x.Id select new { g.Key, x.Id, d, n = g.Count() }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select new { x, n = g.Count() }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select new { x, n = g.Count() }).OrderBy(p => p.x.Id).Select(p => p.x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).OrderByDescending(x => x.Id).Take(2));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) join k in y on x.K equals k.Id select new { k.Name, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) group x by x.N into h select new { h.Key, n = h.Count() }).OrderBy(p => p.Key));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.OrderByDescending(z => z.V).Take(1) where g.Count() > 1 select new { x.Id, n = g.Count() }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.Where(z => z.V < 6) where x.V < g.Max(z => z.V) select new { x.Id, n = g.Count() }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.OrderBy(z => z.V).Skip(1) orderby g.Sum(z => z.V), x.Id select new { x.Id, f = g.First().N, m = g.Where(z => z.V > 2).Count() }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.Select(z => new { z.Id, z.V }) where x.V == g.Max(z => z.V) select new { x.Id, g.Key }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from v in g.Select(z => z.V) where v == g.Max(z => z.V) select new { v, g.Key }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from v in g.Select(z => z.V) where v == g.Max(z => z.V) select v));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.Select(z => new { z.Id, z.V }) where x.V == g.Max(z => z.V) select x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) where g.Count() > 1 from x in g where x.V == g.Max(z => z.V) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) orderby g.Count() descending, g.Key from x in g where x.V == g.Max(z => z.V) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => new { x.K, x.N }) from x in g where x.V == g.Max(z => z.V) orderby g.Key.N, x.Id select new { g.Key.K, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => new { x.K, x.N }) from x in g where x.V == g.Max(z => z.V) orderby x.Id select new { g.Key, x.Id }));
        Same((q, y) => (from x in q group x by x.V % 2 into g from x in g where x.V > g.Key + g.Min(z => z.V) select new { g.Key, x.Id }));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group new { x, k } by k.Name into g from p in g where p.x.V == g.Max(z => z.x.V) select new { g.Key, p.x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x.Id).Count());
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).Sum(x => x.V));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).First());
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).Where(t => t.x.V == t.g.Max(z => z.V)).Take(3).Select(t => new { t.g.Key, t.x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).Skip(1).Where(t => t.x.V == t.g.Max(z => z.V)).Take(3).Select(t => t.x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).Select((t, i) => new { t.g.Key, t.x.Id, i }));
    }

    [Fact]
    public void Values_of_every_kind()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.E == g.Max(z => z.E) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, M = g.Max(z => z.E) }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g orderby g.Min(z => z.E), x.Id select new { x.Id, M = g.Min(z => z.E), I = (int)g.Max(z => z.E) }));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Where(x => x.E == g.Max(z => z.E))));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.D == g.Max(z => z.D) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Min(z => z.D), B = g.Max(z => z.D), C = g.Sum(z => z.O), D = g.Average(z => z.O), E = g.Max(z => z.O) }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.O == g.Max(z => z.O) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.C == g.Max(z => z.C) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.N == g.Min(z => z.N) select new { g.Key, x.Id }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.OrderBy(z => z.N).ThenBy(z => z.Id).Last().V, B = g.Count() > 1 ? "m" : "s" }));
    }

    [Fact]
    public void Values_named_before_the_rows()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g let n = g.Count() let m = g.Min(z => z.V) where n > 1 && x.V > m select new { x.N, n, m, s = g.Sum(z => z.V) + g.Key }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) from x in g where x.V == m select new { g.Key, x.Id, m }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) from x in g select new { g.Key, x.Id, m }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) from x in g where x.V == m select x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) where m > 4 from x in g.Where(z => z.V == m) select new { g.Key, x.Id, m }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) let n = g.Count() where n > 1 orderby m descending, g.Key from x in g where x.V == m select new { g.Key, x.Id, m, n }));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g, n = g.Count() }).OrderByDescending(t => t.n).ThenBy(t => t.g.Key).Take(2).SelectMany(t => t.g));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g, n = g.Count() }).SelectMany(t => t.g.Where(x => x.V > t.n)));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g, n = g.Count() }).SelectMany(t => t.g.Select(x => new { x.Id, t.n })));
        Same((q, y) => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) select new { g.Key, m }));
        Same((q, y) => y.Where(k => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) from x in g where x.V == m select x.Id).Contains(k.Id)));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).DistinctBy(t => t.g.Count()).Select(t => t.x.Id));
    }

    /// <summary>The value that chose them stayed beside them: a set operation after it failed.</summary>
    [Fact]
    public void Whole_rows_have_their_own_columns()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).Concat(q.Where(x => x.Id == 1)));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).Distinct().Count());
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).Union(q.Where(x => x.Id == 5)));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).Except(q.Where(x => x.Id == 1)));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.Where(x => x.V == g.Max(z => z.V)) select x).Except(q.Where(x => x.Id == 1)));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.Where(x => x.V == g.Max(z => z.V)) select x).Concat(q.Where(x => x.Id == 1)));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g.Where(x => x.V == g.Max(z => z.V)) select new { x, g.Key }).Distinct());
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).Join(y, x => x.K, k => k.Id, (x, k) => new { x, k }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Any(z => z.V > 5), B = g.All(z => z.V > 1), C = g.Select(z => z.N).Distinct().Count(), D = string.Join(",", g.Select(z => z.N)) }));
        using var frame = DataFrame.From<X>(Rows);
        var rows = frame.AsQueryable<X>();
        using var chosen = (from g in rows.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x).ToDataFrame();
        Assert.Equal(frame.Columns, chosen.Columns);
        using var inner = (from g in rows.GroupBy(x => x.K) from x in g.Where(x => x.V == g.Max(z => z.V)) select x).ToDataFrame();
        Assert.Equal(frame.Columns, inner.Columns);
        using var named = (from g in rows.GroupBy(x => x.K) let m = g.Max(z => z.V) from x in g where x.V == m select new { x.Id, m }).ToDataFrame();
        Assert.Equal(["Id", "m"], named.Columns);
        // So does a row held beside a value of its group.
        using var held = (from g in rows.GroupBy(x => x.K) from x in g select new { x, n = g.Count() }).ToDataFrame();
        Assert.Equal(frame.Columns, held.Unnest("x").Columns.Where(c => c != "n"));
        Same((q, y) => from g in q.GroupBy(x => new { x.K, x.N }) from x in g where g.Count(z => z.V > g.Key.K) > 0 select new { g.Key.N, x.Id });
    }

    [Fact]
    public void Joins_groupings_and_lists_after_the_rows()
    {
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) join k in y on x.K equals k.Id select new { k.Name, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) join k in y on x.K equals k.Id select new { k.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) join k in y on x.K equals k.Id where k.Id > 1 orderby k.Name, x.Id select new { k.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g join k in y on g.Key equals k.Id where x.V == g.Max(z => z.V) orderby g.Count(), k.Name, x.Id select new { k, x });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g join k in y on g.Count() equals k.Id select new { k.Name, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g join k in y on x.K equals k.Id join j in y on x.V equals j.Id select new { k.Name, J = j.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { N = k == null ? "-" : k.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g join k in y on x.V equals k.Id into ks select new { c = ks.Count(), x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from k in y where k.Id == x.V select new { k.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from k in y.Where(k => k.Id == x.V) select new { k.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from k in y.Where(k => k.Id <= x.V).OrderByDescending(k => k.Id).Take(1) select new { k.Name, x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from k in y where k.Id == g.Count() select new { k.Name, x.Id });
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) group x by x.N into h select new { h.Key, n = h.Count() }).OrderBy(p => p.Key));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g group x.V by g.Count() into h select new { h.Key, n = h.Sum() }).OrderBy(p => p.Key));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) group x by g.Key into h select new { h.Key, n = h.Count(), m = h.Min(z => z.Id) }).OrderBy(p => p.Key));
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g group new { x, n = g.Count() } by x.V > 4 into h orderby h.Key select new { h.Key, s = h.Sum(p => p.n), m = h.Max(p => p.x.Id) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) from h in new[] { 1, 2 } select new { x.Id, h });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) from t in x.L select new { x.Id, t, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from t in x.L where t > 1 select new { x.Id, t });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from t in x.L where t > g.Count() select new { x.Id, t });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where y.Any(k => k.Id == x.V) select new { x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where y.Any(k => k.Id == g.Count() && k.Id < x.V) select new { x.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, c = y.Count(k => k.Id < x.V), n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g let c = y.Count(k => k.Id < x.V) where c > g.Count() orderby c, x.Id select new { x.Id, c });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g let a = new { x.Id, M = g.Max(z => z.V) } where a.M > 5 select new { a.Id, a.M, g.Key });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { a = g.Count(), b = g.Sum(z => z.V), c = g.Min(z => z.V), d = g.Max(z => z.V), e = g.Average(z => z.V), f = g.Min(z => z.Id), h = g.Max(z => z.Id), x.Id });
        Same((q, y) => from g in (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => p.k.Name) from p in g where p.x.V == g.Max(z => z.x.V) orderby p.x.Id select p);
        Same((q, y) => from g in (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => p.k.Name) from p in g where p.x.V == g.Max(z => z.x.V) orderby p.x.Id select new { p.k.Name, p.x, n = g.Count() });
        Same((q, y) => from g in (from x in q select new { x.Id, x.K, x.V }).GroupBy(p => p.K) from p in g where p.V == g.Max(z => z.V) orderby p.Id select p);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Where(z => z.V > 2).Select(z => z.Id).FirstOrDefault(), B = g.MaxBy(z => z.V).N });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.C == g.Max(z => z.C) select new { g.Key, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Max(z => z.C) > 'd' select new { g.Key, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Count(z => z.V > g.Key) > 1 select new { g.Key, x.Id });
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).TakeWhile(t => t.x.V < t.g.Sum(z => z.V)).Select(t => t.x));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).Where((t, i) => i % 2 == 0 && t.g.Count() > 1).Select(t => new { t.x.Id, t.g.Key }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { g, x }).OrderBy(t => t.x.Id).Reverse().Select(t => t.x.Id));
    }

    [Fact]
    public void Groups_of_single_values()
    {
        Same((q, y) => q.Select(x => x.V).GroupBy(v => v % 2).SelectMany(g => g.Where(v => v == g.Max())));
        Same((q, y) => from g in q.Select(x => x.V).GroupBy(v => v % 2) from v in g where v == g.Max() select new { v, g.Key, n = g.Count() });
        Same((q, y) => from g in q.Select(x => x.V).GroupBy(v => v % 2) from v in g where v == g.Max() select v);
        Same((q, y) => from g in q.Select(x => x.V).GroupBy(v => v % 2) from v in g orderby v descending where v < g.Max() select v + g.Min());
        Same((q, y) => q.Select(x => x.V).GroupBy(v => v % 2).SelectMany(g => g.Select(v => new { v, n = g.Count() })));
        Same((q, y) => q.Select(x => x.V).GroupBy(v => v % 2).SelectMany(g => g.OrderBy(v => v).Skip(1), (g, v) => new { v, n = g.Count() }));
    }

    [Fact]
    public void Inside_another_query()
    {
        Same((q, y) => y.Select(k => new { k.Id, n = (from g in q.Where(x => x.K <= k.Id).GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x.Id).Count() }));
        Same((q, y) => y.Where(k => (from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) select x.Id).Contains(k.Id)));
        Same((q, y) => y.Where(k => (from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) from x in g where x.V == m select x.Id).Contains(k.Id)));
        Same((q, y) => from k in y from p in (from g in q.Where(x => x.K == k.Id).GroupBy(x => x.N) from x in g where x.V == g.Max(z => z.V) select x) select new { k.Id, P = p.Id });
    }

    [Fact]
    public void A_method_reads_a_value_of_the_group()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, S = Own(g.Count(), x.V) }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where Own(g.Count(), x.V).Length == 3 select x));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g, (g, x) => Own(g.Count(), x.V)));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Where(x => x.V < g.Count()), (g, x) => Own(g.Key, x.V)));
    }

    /// <summary>A row beside up to 16 values of its group.</summary>
    [Fact]
    public void Many_values_of_a_group_in_the_clauses_after_it()
    {
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g orderby x.Id select new { v0 = g.Count(), v1 = g.Sum(z => z.V), v2 = g.Min(z => z.V), v3 = g.Max(z => z.V), v4 = g.Average(z => z.V), v5 = g.Min(z => z.Id), x.Id, x });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g orderby x.Id select new { v0 = g.Count(), v1 = g.Sum(z => z.V), v2 = g.Min(z => z.V), v3 = g.Max(z => z.V), v4 = g.Average(z => z.V), v5 = g.Min(z => z.Id), v6 = g.Max(z => z.Id), x.Id, x });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g orderby x.Id select new { v0 = g.Count(), v1 = g.Sum(z => z.V), v2 = g.Min(z => z.V), v3 = g.Max(z => z.V), v4 = g.Average(z => z.V), v5 = g.Min(z => z.Id), v6 = g.Max(z => z.Id), v7 = g.Sum(z => z.Id), v8 = g.Min(z => z.N), v9 = g.Max(z => z.N), v10 = g.Average(z => z.Id), v11 = g.Count(z => z.V > 2), v12 = g.Max(z => z.O), v13 = g.Min(z => z.O), v14 = g.Any(z => z.V > 5), v15 = g.Sum(z => z.V * z.Id), x.Id, x });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g orderby x.Id where g.Max(z => z.V) > 2 && x.V > g.Min(z => z.V) select new { v0 = g.Count(), v1 = g.Sum(z => z.V), v2 = g.Min(z => z.V), v3 = g.Max(z => z.V), v4 = g.Average(z => z.V), v5 = g.Min(z => z.Id), v6 = g.Max(z => z.Id), v7 = g.Sum(z => z.Id), x.Id, x });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g join k in y on x.K equals k.Id orderby g.Count(), k.Name, x.Id select new { k, x, a = g.Sum(z => z.V), b = g.Min(z => z.V), c = g.Max(z => z.V), d = g.Average(z => z.V), e = g.Min(z => z.Id), f = g.Max(z => z.Id) });
    }

    [Fact]
    public void What_still_needs_the_group_is_refused()
    {
        Refused(q => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) group x by x.N);
        // More values than a row carries; of the rows themselves any number.
        Refused(q => from g in q.GroupBy(x => x.K) from x in g orderby x.Id select new { v0 = g.Count(), v1 = g.Sum(z => z.V), v2 = g.Min(z => z.V), v3 = g.Max(z => z.V), v4 = g.Average(z => z.V), v5 = g.Min(z => z.Id), v6 = g.Max(z => z.Id), v7 = g.Sum(z => z.Id), v8 = g.Min(z => z.N), v9 = g.Max(z => z.N), v10 = g.Average(z => z.Id), v11 = g.Count(z => z.V > 2), v12 = g.Max(z => z.O), v13 = g.Min(z => z.O), v14 = g.Any(z => z.V > 5), v15 = g.Sum(z => z.V * z.Id), v16 = g.Max(z => z.V + z.Id), x.Id, x });
    }

    /// <summary><c>GroupBy(x => x.K, x => x.V)</c>: the group holds the elements, its key and aggregates are read beside them.</summary>
    [Fact]
    public void Rows_of_chosen_elements()
    {
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Select(v => new { g.Key, v, M = g.Max() })));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => v == g.Max())));
        Same((q, y) => q.GroupBy(x => x.K, x => new { x.Id, x.V }).SelectMany(g => g.Where(v => v.V == g.Max(z => z.V))));
        Same((q, y) => q.GroupBy(x => x.K, x => new { x.Id, x.V }).SelectMany(g => g.OrderByDescending(v => v.V).ThenBy(v => v.Id).Take(1)));
        Same((q, y) => q.GroupBy(x => x.K, x => new { x.Id, W = x.V * 2 }).SelectMany(g => g.Where(v => v.W > 4).Select(v => new { v.Id, v.W, g.Key, n = g.Count() })));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g, (g, v) => new { g.Key, v, D = g.Max() - v }));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => v > 2).Take(1), (g, v) => new { g.Key, v, n = g.Count() }));
        Same((q, y) => q.GroupBy(x => x.K, x => x.L).SelectMany(g => g.Select(l => l.Length)));
        Same((q, y) => q.GroupBy(x => x.K, x => x.E).SelectMany(g => g.Where(e => e == g.Max())));
        Same((q, y) => q.GroupBy(x => x.K, x => x.D).SelectMany(g => g.Where(e => e == g.Max()), (g, d) => new { g.Key, d }));
        Same((q, y) => q.GroupBy(x => x.K, x => x.D).SelectMany(g => g.OrderBy(d => d)));
        Same((q, y) => q.GroupBy(x => x.K, x => x.O).SelectMany(g => g.Where(e => e == g.Max()), (g, d) => new { g.Key, d }));
        Same((q, y) => q.GroupBy(x => x.O, x => x.Id).SelectMany(g => g, (g, d) => new { g.Key, d, n = g.Count() }));
        Same((q, y) => q.GroupBy(x => x.N, x => ValueTuple.Create(x.Id, x.V)).SelectMany(g => g.Where(t => t.Item2 == g.Max(z => z.Item2))));
        Same((q, y) => q.GroupBy(x => x.N, x => ValueTuple.Create(x.Id, x.V)).SelectMany(g => g, (g, t) => new { g.Key, t.Item1, S = g.Sum(z => z.Item2) }));
        Same((q, y) => q.GroupBy(x => x.N, x => new { x }).SelectMany(g => g, (g, t) => new { g.Key, t.x.Id, S = g.Sum(z => z.x.V) }));
        Same((q, y) => q.GroupBy(x => new { x.K, x.N }, x => x.V).SelectMany(g => g, (g, v) => new { g.Key.N, g.Key.K, v, S = g.Sum() }));
        Same((q, y) => q.GroupBy(x => new { x.K, x.N }, x => x.V).SelectMany(g => g.Select(v => new { g.Key, v })));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Skip(1)).Sum());
        Same((q, y) => q.GroupBy(x => x.K, x => x.N).SelectMany(g => g.Select(n => n + g.Count())));
        Same((q, y) => q.GroupBy(x => x.K, x => x.N.ToUpper()).SelectMany(g => g.Where(n => n != g.Min())));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).Where(g => g.Count() > 1).OrderByDescending(g => g.Key).SelectMany(g => g.Where(v => v == g.Max())));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).OrderByDescending(g => g.Sum()).Take(2).SelectMany(g => g, (g, v) => new { g.Key, v }));
        Same((q, y) => q.GroupBy(x => x.K, x => new { x.Id, V = (double)x.V }).SelectMany(g => g.Where(t => t.V > g.Average(z => z.V)).Select(t => t.V / 2)));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Select(v => Own(g.Count(), v))));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => v > 2), (g, v) => new { g, v }).Select(t => new { t.v, t.g.Key, m = t.g.Min() }));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => g.Max() - v > 0)));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => v > 1).Take(1).Select(v => g.Max() * 10 + v)));
        Same((q, y) => q.GroupBy(x => x.K, x => new { A = x.V, B = new { x.Id, x.N } }).SelectMany(g => g.Where(v => v.A == g.Max(z => z.A)).Select(v => v.B.Id)));
        Same((q, y) => q.GroupBy(x => x.K, x => new { A = x.V, B = new { x.Id, x.N } }).SelectMany(g => g, (g, v) => new { v.B, M = g.Max(z => z.B.N) }));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => v == g.First())));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => g.Contains(3))));
        Same((q, y) => q.GroupBy(x => x.K, x => x).SelectMany(g => g.Where(v => v.V == g.Max(z => z.V))));
        Same((q, y) => q.GroupBy(x => x.K, x => Own(x.Id, x.V)).SelectMany(g => g.Where(v => v != g.Min())));
    }

    /// <summary><c>group x.V by x.K into g from v in g ..</c></summary>
    [Fact]
    public void Clauses_after_the_rows_of_chosen_elements()
    {
        Same((q, y) => from g in q.GroupBy(x => x.K, x => x.V) from v in g where v == g.Max() orderby g.Key select new { g.Key, v });
        Same((q, y) => from g in q.GroupBy(x => x.K, x => x.V) from v in g orderby v, g.Key select v);
        Same((q, y) => from g in q.GroupBy(x => x.K, x => new { x.Id, x.N }) from v in g where g.Count() > 1 orderby v.N, v.Id select new { v, g.Key });
        Same((q, y) => from g in q.GroupBy(x => x.K, x => new { x.Id, x.N }) from v in g where g.Count() > 1 orderby v.N, v.Id select v);
        Same((q, y) => from g in q.GroupBy(x => x.K, x => new { x.Id, x.N }) let n = g.Count() where n > 1 from v in g select new { v.Id, n, F = g.Min(z => z.N) });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g from p in g where p.V == g.Max(z => z.V) orderby p.Id select new { g.Key.Name, p.Id });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k.Name into g from p in g where p.V == g.Max(z => z.V) orderby p.Id select p);
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k.Name into g from p in g where p.V == g.Max(z => z.V) orderby p.Id select new { g.Key, p, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group k by x.V into g from p in g orderby g.Key, p.Id select new { g.Key, p.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k.Name into g from p in g.OrderByDescending(z => z.V).ThenBy(z => z.Id).Take(1) select new { g.Key, p.Id, t = g.Sum(z => z.V) });
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by k.Name into g from p in g.Where(z => z.V < g.Max(w => w.V)) select p).Count());
        Same((q, y) => from x in q let w = x.V * 2 group new { x, w } by x.K into g from p in g where p.w == g.Max(z => z.w) select new { p.x.Id, p.w, g.Key });
        Same((q, y) => from x in q let w = x.V * 2 group w by x.K into g from p in g where p == g.Max() select new { p, g.Key });
        Same((q, y) => from x in q where x.Id > 1 group x by x.N into g where g.Count() > 1 from p in g orderby p.Id select new { g.Key, p.Id, s = g.Sum(z => z.V) });
        Same((q, y) => from g in q.GroupBy(x => x.O) from x in g where x.V == g.Max(z => z.V) select new { g.Key, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K, x => x.V) from v in g join k in y on g.Key equals k.Id where v == g.Max() select new { k.Name, v });
        Same((q, y) => from g in q.GroupBy(x => x.K, x => x.V) from v in g group v by g.Count() into h orderby h.Key select new { h.Key, S = h.Sum() });
        Same((q, y) => y.Select(k => new { k.Id, M = q.Where(x => x.K == k.Id).GroupBy(x => x.N, x => x.V).SelectMany(g => g.Where(v => v == g.Max())).Sum() }));
        Same((q, y) => y.Select(k => new { k.Id, M = q.GroupBy(x => x.N, x => x.V).SelectMany(g => g.Where(v => v == g.Max())).Count(v => v > k.Id) }));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => g.Count(w => w == v) > 1)));
    }
}
