using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Pairs within a group (<c>from a in g from b in g where a.Id &lt; b.Id</c>) and values of a group that read one of its elements
/// (<c>g.Count(z => z.V > x.V)</c>), compared with LINQ to Objects.
/// </summary>
public class LinqGroupPairTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private record Y(int Id, string Name);
    private record KeyRec(int K, string N);
    private record Two(int A, int B);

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
        string expected = Outcome(query, Rows.AsQueryable(), Names.AsQueryable()), actual = InEngine(query);
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    /// <summary>The result, or the type of the exception it fails with.</summary>
    private static string Outcome(Func<IQueryable<X>, IQueryable<Y>, object> query, IQueryable<X> rows, IQueryable<Y> names)
    {
        try { return Text(query(rows, names)); }
        catch (ArgumentException failure) { return failure.GetType().Name; }
    }

    private static string InEngine(Func<IQueryable<X>, IQueryable<Y>, object> query)
    {
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        return Outcome(query, rows.AsQueryable<X>(), names.AsQueryable<Y>());
    }

    /// <summary>
    /// Pairs within a group written with methods, `GroupBy(..).SelectMany(g => from a in g from b in g ..)`: the steps after the
    /// inner SelectMany follow the flattened one, also one that reads the group. They were refused.
    /// </summary>
    [Fact]
    public void Pairs_within_a_group_written_with_methods()
    {
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => from a in g from b in g where a.Id < b.Id select new { a = a.Id, b = b.Id }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => from a in g from b in g select a.Id * 10 + b.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.SelectMany(a => g.Where(b => b.Id > a.Id), (a, b) => new { a.Id, B = b.Id }).Select(p => p.Id + p.B)).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => from a in g from b in g where a.V > b.V select new { a.Id, b.V }).OrderBy(p => p.Id).ThenBy(p => p.V).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => (from a in g from b in g where a.Id != b.Id select a.Id + b.Id).Where(s => s > 5)).ToList());
        // A step after it may read the group too: its key, an aggregate.
        Native((q, y) => q.GroupBy(x => x.K).SelectMany(g => from a in g from b in g where a.Id < b.Id && g.Key > 1 select a.Id));
        Native((q, y) => q.GroupBy(x => x.K).SelectMany(g => (from a in g from b in g where a.Id != b.Id select new { a, b }).Where(p => p.a.V + p.b.V > g.Count()).Select(p => p.a.Id * 10 + p.b.Id)));
        Native((q, y) => q.GroupBy(x => x.K).SelectMany(g => (from a in g from b in g select a.V - b.V).Select(d => d + g.Key).Where(d => d > g.Min(x => x.V))));
    }

    /// <summary>Pairs of the items of a list column written with methods, `x.L.SelectMany(a => x.L, ..)`: they were refused.</summary>
    [Fact]
    public void Pairs_of_a_list_column_written_with_methods()
    {
        Same((q, y) => q.SelectMany(x => x.L.SelectMany(a => x.L, (a, b) => a * b)).ToList());
        Same((q, y) => q.SelectMany(x => x.L.SelectMany(a => x.L, (a, b) => a * b).Where(v => v > 2)).ToList());
        Same((q, y) => q.SelectMany(x => x.L.SelectMany(a => x.L, (a, b) => new { x.Id, a, b })).ToList());
        Same((q, y) => q.SelectMany(x => x.L.SelectMany(a => x.L.Where(b => b > a), (a, b) => a + b)).ToList());
        Same((q, y) => q.SelectMany(x => from a in x.L from b in x.L where a != b select a + b).ToList());
        Native((q, y) => q.SelectMany(x => x.L.SelectMany(a => x.L, (a, b) => a * b).Where(v => v > x.K).Select(v => v + x.Id)));
        using var rows = DataFrame.From<X>(Rows);
        var plan = ((Kaminari.Samidare.IQueryExplainable)rows.AsQueryable<X>().SelectMany(x => x.L.SelectMany(a => x.L, (a, b) => a * b).Where(v => v > 2))).InspectPlan(true);
        Assert.False(plan.HasUdf || plan.HasClientProjection || plan.HasClientPredicates || plan.IsFullFallback, plan.FormatReport());
    }

    [Fact]
    public void Pairs_within_a_group()
    {
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id select new { a, b });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id orderby b.Id descending, a.Id select new { g.Key, A = a.Id, B = b.Id, n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id && g.Count() > 2 select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g.Where(b => b.Id > a.Id) select new { A = a.Id, B = b.Id, g.Key });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g.Where(b => b.Id > a.Id).DefaultIfEmpty() select new { A = a.Id, B = b == null ? 0 : b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g.Where(b => b.Id > a.Id).OrderByDescending(b => b.V).ThenBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g from c in g where a.Id < b.Id && b.Id < c.Id select new { A = a.Id, B = b.Id, C = c.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id group b by a.Id into h select new { h.Key, n = h.Count() });
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g, (g, a) => new { g, a }).SelectMany(t => t.g, (t, b) => new { t.a, b }).Where(p => p.a.Id < p.b.Id).Select(p => new { A = p.a.Id, B = p.b.Id }));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g, (g, a) => new { g, a }).SelectMany(t => t.g.Where(b => b.Id > t.a.Id)).Select(b => b.Id));
        Same((q, y) => from g in q.GroupBy(x => x.K) where g.Count() > 1 from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K).OrderByDescending(g => g.Count()).Take(1) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) let m = g.Max(z => z.V) from a in g from b in g where a.Id < b.Id && a.V == m select new { A = a.Id, B = b.Id, m });
    }

    /// <summary>Nulls and NaNs are keys like others; so is an entity that is missing.</summary>
    [Fact]
    public void The_rows_of_a_group_share_its_key()
    {
        Same((q, y) => from g in q.GroupBy(x => x.O) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.D) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => (double?)(x.K == 3 ? null : x.D)) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => (float)x.D) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => new { x.K, x.O }) from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => new { M = x.V % 2, x.O }) from a in g from b in g where a.Id < b.Id select new { g.Key.M, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.E) from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.C) from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.N) from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => x.N == "b") from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from g in q.GroupBy(x => new { p = new { x.K, M = x.V % 2 } }) from a in g from b in g where a.Id < b.Id select new { g.Key.p.K, A = a.Id, B = b.Id });
        Same((q, y) => from g in (from x in q join k in y on x.K equals k.Id select new { x, k }).GroupBy(p => p.k) from a in g from b in g where a.x.Id < b.x.Id select new { g.Key, A = a.x.Id, B = b.x.Id });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.Id, B = b.Id });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from a in g select new { a.Id, c = g.Count(z => z.Id < a.Id) });
    }

    /// <summary>
    /// The rank counts of the pairs read in no order (a sum, which leaves the sort into group order out) and in order (the
    /// first, the last, the elements as a list).
    /// </summary>
    [Fact]
    public void Rank_counts_of_pairs_with_terminals()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) }).Sum(p => p.R * p.Id));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V >= x.V) }).Sum(p => (long)p.R));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) }).Max(p => p.R * 10 + p.Id));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) }).First());
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) }).Last());
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) }).Select(p => p.Id * 10 + p.R).ToList());
    }

    /// <summary>
    /// Rows of each group cut by their places (Take, Skip, TakeLast, SkipLast) and read in order: the places order the rows at
    /// the end, ties (equal values) and nulls included, and a later OrderBy orders them again.
    /// </summary>
    [Fact]
    public void Places_within_groups_keep_the_order()
    {
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.OrderByDescending(x => x.V).Take(2)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.OrderBy(x => x.V).Skip(1)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.N).SelectMany(g => g.OrderByDescending(x => x.O).TakeLast(2)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.N).SelectMany(g => g.OrderBy(x => x.O).ThenByDescending(x => x.V).SkipLast(1)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.N).SelectMany(g => g.OrderByDescending(x => x.V).Take(3).Where(x => x.Id != 3)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.N).SelectMany(g => g.Take(2)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.N).SelectMany(g => g.OrderByDescending(x => x.V).Take(3).OrderBy(x => x.Id)).Select(x => x.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.N).SelectMany(g => g.OrderBy(x => x.V).Skip(1).Take(2), (g, x) => new { g.Key, x.Id }).ToList());
    }

    [Fact]
    public void Values_of_a_group_read_the_element()
    {
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) + 1, n = g.Count(), s = g.Sum(z => z.V) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Count(z => z.V > x.V) == 0 select new { x.Id, g.Key });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where !g.Any(z => z.V > x.V) select x.Id);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.All(z => z.V <= x.V) select x);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, S = g.Where(z => z.Id < x.Id).Sum(z => z.V) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, M = g.Where(z => z.Id < x.Id).Max(z => (int?)z.V) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, M = g.Where(z => z.Id < x.Id).Select(z => (int?)z.V).Max() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, M = g.Where(z => z.Id < x.Id).Select(z => z.V).Sum() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, P = g.Where(z => z.Id < x.Id).OrderByDescending(z => z.Id).Select(z => z.N).FirstOrDefault() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, P = g.Where(z => z.Id < x.Id).OrderByDescending(z => z.Id).FirstOrDefault() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g let r = g.Count(z => z.V > x.V) where r < 2 orderby g.Key, r, x.Id select new { g.Key, r, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g orderby g.Count(z => z.V > x.V), x.Id select x.Id);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Count(z => z.V > x.V && z.Id > g.Key) == 0 select x.Id);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Select(z => z.V).Contains(x.V + 2) select x.Id);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, L = g.Where(z => z.Id < x.Id).Select(z => z.Id).ToList() });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Where(z => z.Id <= x.Id).Average(z => z.V) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Min(z => Math.Abs(z.V - x.V)) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V > g.Where(z => z.Id != x.Id).Select(z => z.V).DefaultIfEmpty().Max() select x.Id);
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Count(z => z.V > x.V) == 0 join k in y on x.K equals k.Id select new { k.Name, x.Id });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, R = g.Count(z => z.V > x.V), S = g.Count(z => z.V < x.V), U = g.Count(z => z.Id < x.Id && z.V == x.V) });
    }

    [Fact]
    public void So_do_the_steps_within_a_group_and_groups_of_chosen_elements()
    {
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Where(x => g.Count(z => z.V > x.V) == 0)));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Where(x => !g.Any(z => z.V > x.V)).Select(x => new { x.Id, g.Key })));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Where(x => g.Count(z => z.V > x.V) < 2).OrderBy(x => x.V).Take(1), (g, x) => new { g.Key, x.Id }));
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Select(x => new { x.Id, R = g.Count(z => z.V > x.V) })));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V).SelectMany(g => g.Where(v => g.Count(w => w > v) == 0), (g, v) => new { g.Key, v }));
        Same((q, y) => from g in q.GroupBy(x => x.K, x => x.V) from a in g from b in g where a < b select new { g.Key, a, b });
        Same((q, y) => from g in q.GroupBy(x => x.K, x => new { x.Id, W = x.V * 2 }) from a in g from b in g where a.Id < b.Id select new { g.Key, A = a.W, B = b.W });
        Same((q, y) => from g in q.GroupBy(x => x.K, x => new { x.Id, W = x.V * 2 }) from a in g select new { a.Id, R = g.Count(b => b.W > a.W) });
        Same((q, y) => from g in q.Select(x => x.V).GroupBy(v => v % 2) from v in g where g.Count(w => w > v) == 0 select new { g.Key, v });
        Same((q, y) => from g in q.Select(x => x.V).GroupBy(v => v % 2) from v in g from w in g where v < w select new { v, w });
    }

    [Fact]
    public void The_grouped_rows_are_a_query()
    {
        Same((q, y) => from g in q.Where(x => x.V > 2).GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in q.OrderByDescending(x => x.Id).Take(5).GroupBy(x => x.K) from a in g from b in g select new { A = a.Id, B = b.Id });
        Same((q, y) => from g in (from x in q join k in y on x.K equals k.Id select new { x.Id, k.Name, x.V }).GroupBy(p => p.Name) from x in g select new { x.Id, R = g.Count(z => z.V > x.V) });
        Same((q, y) => y.Select(k => new { k.Id, n = (from g in q.Where(b => b.K == k.Id).GroupBy(b => b.N) from x in g from z in g where x.Id < z.Id select x).Count() }));
        Same((q, y) => q.Select(x => new { x.Id, x.K, W = x.V * 2 }).GroupBy(p => p.K).SelectMany(g => g, (g, p) => new { p.Id, R = g.Count(z => z.W > p.W) }));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id select 1).Count());
        Same((q, y) => from g in q.GroupBy(x => x.K) from a in g from t in a.L where g.Any(z => z.Id == t) select new { a.Id, t });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g select new { x.Id, Top = g.Where(z => z.V == g.Max(w => w.V)).Count(z => z.Id != x.Id) });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from k in y.Where(k => k.Id == g.Count(z => z.V > x.V)) select new { x.Id, k.Name });
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g from k in y where g.Any(z => z.V == k.Id) select new { x.Id, k.Name });
    }

    [Fact]
    public void Pairs_are_a_join()
    {
        using var rows = DataFrame.From<X>(Rows);
        var pairs = from g in rows.AsQueryable<X>().GroupBy(x => x.D) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id };
        var plan = ((Kaminari.Samidare.IQueryExplainable)pairs).InspectPlan(true);
        Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasClientProjection || plan.HasUdf, plan.FormatReport());
        Assert.Contains("INNER JOIN", plan.NativePlan);
    }

    [Fact]
    public void What_needs_the_group_as_a_list_is_refused()
    {
        Refused((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Contains(x) select x.Id);
        // A method of the user's that takes the group itself.
        Refused((q, y) => q.GroupBy(x => x.K).SelectMany(g => g, (g, x) => Both(g, x)).Select(p => p.Item2.Id));
        Refused((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.OrderBy(x => g.Count(z => z.V > x.V)).Take(1), (g, x) => new { g.Key, x.Id }));
        Refused((q, y) => from a in q from g in q.Where(b => b.K == a.K).GroupBy(b => b.N) from x in g where g.Count(z => z.V > x.V) == 0 select new { a.Id, B = x.Id });
        // The rows of another group each time they are read.
        Refused((q, y) => from g in q.Shuffle().GroupBy(x => x.K) from a in g from b in g where a.Id < b.Id select a.Id);
    }

    private static void Refused(Func<IQueryable<X>, IQueryable<Y>, object> query) => Assert.Throws<PolarsPushdownException>(() => InEngine(query));

    private static (IGrouping<int, X>, X) Both(IGrouping<int, X> group, X element) => (group, element);

    /// <summary>A SelectMany within that of a group is the SelectMany of the pairs of the group and its elements.</summary>
    [Fact]
    public void A_SelectMany_within_a_group_is_one_of_pairs()
    {
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.SelectMany(a => g), (g, b) => new { g.Key, b.Id }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.SelectMany(a => g, (a, b) => new { A = a.Id, B = b.Id })).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.SelectMany(a => g.Where(b => b.V > a.V), (a, b) => new { g.Key, A = a.Id, B = b.Id })).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.Where(a => a.V > 2).SelectMany(a => g, (a, b) => new { A = a.Id, B = b.Id }), (g, p) => new { g.Key, p.A, p.B }).ToList());
        Same((q, y) => q.Chunk(3).SelectMany(c => c.SelectMany(a => c), (c, b) => b.Id).ToList());
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g.SelectMany(a => g), (g, b) => b.Id).Concat(q.GroupBy(x => x.N).SelectMany(g => g.SelectMany(a => g), (g, b) => b.Id)).ToList());
        // Pairs made by ValueTuple.Create, as by its constructor.
        Same((q, y) => q.GroupBy(x => x.K).SelectMany(g => g, (g, a) => ValueTuple.Create(g, a)).SelectMany(t => t.Item1, (t, b) => new { t.Item1.Key, A = t.Item2.Id, B = b.Id }).ToList());
    }

    /// <summary>A value of the whole group in the steps within it (<c>g.Where(x => x.V > g.Average(z => z.V))</c>), not of the element.</summary>
    [Fact]
    public void Values_of_the_whole_group_in_its_steps()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, Ids = g.Where(x => x.V > g.Average(z => z.V)).Select(x => x.Id).ToList() }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, Ids = g.OrderBy(x => x.V - g.Min(z => z.V)).ThenBy(x => x.Id).Select(x => x.Id).ToList() }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, F = g.Where(x => x.V == g.Max(z => z.V)).OrderBy(x => x.Id).First().Id }).ToList());
        Same((q, y) => q.GroupBy(x => x.N).Select(g => new { g.Key, N = g.Count(x => x.V >= g.Max(z => z.V)), S = g.Where(x => x.D < g.Max(z => z.D)).Sum(x => x.V) }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, Above = g.Where(x => x.V * 2 > g.Sum(z => z.V)).Select(x => x.N).ToList(), Diffs = g.Select(x => x.V - g.Min(z => z.V)).ToList() }).ToList());
    }

    /// <summary>How many rows of a group are above or below a row (<c>g.Count(z => z.V > x.V)</c>): its rank in the group.</summary>
    [Fact]
    public void Counts_above_and_below_a_row_are_its_rank()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Count(z => z.V > x.V), B = g.Count(z => z.V >= x.V), C = g.Count(z => z.V < x.V), D = g.Count(z => z.V <= x.V) }).ToList());
        Same((q, y) => (from g in q.GroupBy(x => x.N) from x in g select new { x.Id, A = g.Count(z => x.V < z.V), B = g.Count(z => x.V >= z.V) }).ToList());
        // NaN compares with nothing; a null with nothing either.
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g select new { x.Id, A = g.Count(z => z.D > x.D), B = g.Count(z => z.D <= x.D), C = g.Count(z => z.O > x.O), D = g.Count(z => z.O <= x.O) }).ToList());
        // A subquery of the same rows, also filtered alike; one over other rows than the outer ones.
        Same((q, y) => q.Select(x => new { x.Id, C = q.Count(z => z.K == x.K && z.V > x.V) }).ToList());
        Same((q, y) => q.Where(x => x.V > 2).Select(x => new { x.Id, C = q.Where(z => z.V > 2).Count(z => z.K == x.K && z.V <= x.V) }).ToList());
        Same((q, y) => q.Where(x => x.V > 2).Select(x => new { x.Id, C = q.Count(z => z.K == x.K && z.V > x.V) }).ToList());
        // A key that may be null: C#'s == matches null with null.
        Same((q, y) => q.Select(x => new { x.Id, C = q.Count(z => z.O == x.O && z.V < x.V) }).ToList());
        Same((q, y) => q.Select(x => new { x.Id, C = q.Count(z => z.K == x.K && z.N == x.N && z.D >= x.D) }).ToList());
    }

    [Fact]
    public void A_count_above_a_row_is_a_rank_not_a_join()
    {
        using var rows = DataFrame.From<X>(Rows);
        var counts = from g in rows.AsQueryable<X>().GroupBy(x => x.K) from x in g select new { x.Id, C = g.Count(z => z.V > x.V) };
        var plan = ((Kaminari.Samidare.IQueryExplainable)counts).InspectPlan(true);
        Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasClientProjection || plan.HasUdf, plan.FormatReport());
        Assert.Contains("rank", plan.NativePlan);
        Assert.DoesNotContain("JOIN", plan.NativePlan);
    }

    /// <summary>A step within a group by a value of the group for each element (<c>g.OrderBy(x => g.Count(z => z.V > x.V))</c>).</summary>
    [Fact]
    public void Steps_within_a_group_by_a_value_for_each_element()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, Ids = g.OrderBy(x => g.Count(z => z.V > x.V)).ThenBy(x => x.Id).Select(x => x.Id).ToList() }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, F = g.OrderBy(x => g.Count(z => z.D > x.D)).ThenBy(x => x.Id).First().Id }).ToList());
        Same((q, y) => q.GroupBy(x => x.N).Select(g => new { g.Key, Ids = g.Where(x => g.Count(z => z.V > x.V) < 2).Select(x => x.Id).ToList(), N = g.Count() }).ToList());
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => g.Count(z => z.V < x.V)), Top = g.Count(x => g.Count(z => z.V > x.V) == 0) }).ToList());
        Same((q, y) => q.GroupBy(x => x.O).Select(g => new { g.Key, Ids = g.Where(x => g.Count(z => z.V >= x.V) * 2 > g.Count()).OrderBy(x => x.Id).Select(x => x.Id).ToList() }).ToList());
    }

    /// <summary>A key of several values (a tuple, an anonymous object) with such steps: the engine failed ("Item1" not found).</summary>
    [Fact]
    public void Steps_by_a_value_for_each_element_with_a_key_of_several_values()
    {
        Native((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).Select(h => new { h.Key, Ids = h.OrderBy(x => h.Count(z => z.V > x.V)).ThenBy(x => x.Id).Select(x => x.Id).ToList() }));
        Native((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.V > 4)).Select(h => new { h.Key, S = h.Sum(x => h.Count(z => z.D < x.D)), W = h.Where(x => h.Count(z => z.K >= x.K) * 2 > h.Count()).Select(x => x.Id).ToList() }));
        Native((q, y) => q.GroupBy(x => Tuple.Create(x.K, x.O)).Select(h => new { h.Key.Item1, Ids = h.Where(x => h.Count(z => z.V > x.V) < 2).Select(x => x.Id).ToList() }));
        Native((q, y) => q.GroupBy(x => new { x.K, M = x.V % 2 }).Select(h => new { h.Key.K, h.Key.M, F = h.OrderBy(x => h.Count(z => z.V > x.V)).ThenBy(x => x.Id).First().Id }));
    }

    [Fact]
    public void Steps_by_a_value_for_each_element_run_in_the_engine()
    {
        using var rows = DataFrame.From<X>(Rows);
        var ranked = rows.AsQueryable<X>().GroupBy(x => x.K).Select(g => new { g.Key, Ids = g.OrderBy(x => g.Count(z => z.V > x.V)).ThenBy(x => x.Id).Select(x => x.Id).ToList() });
        var plan = ((Kaminari.Samidare.IQueryExplainable)ranked).InspectPlan(true);
        Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasClientProjection || plan.HasUdf, plan.FormatReport());
    }

    /// <summary>The query in the engine alone, without a callback, its result as LINQ to Objects gives it.</summary>
    private static void Native<T>(Func<IQueryable<X>, IQueryable<Y>, IQueryable<T>> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        Same((q, y) => query(q, y).ToList(), shape);
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        var plan = ((Kaminari.Samidare.IQueryExplainable)query(rows.AsQueryable<X>(), names.AsQueryable<Y>())).InspectPlan(true);
        Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasClientProjection || plan.HasUdf, $"{shape}\n{plan.FormatReport()}");
    }

    /// <summary>
    /// A group held in the rows of a join (`(g, z) => new { g, z }`) or of a selection (`new { g.Key, G = g }`), read by the
    /// steps after it: its key and its aggregates, made once a group before the join. They were refused.
    /// </summary>
    [Fact]
    public void A_group_held_in_a_row_is_read_by_the_steps_after_it()
    {
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).Select(p => new { p.g.Key, C = p.g.Count(), p.z.Name }));
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).Where(p => p.g.Count() > 1).Select(p => new { p.g.Key, p.z.Name }));
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).Where(p => p.z.Id > 1).Select(p => new { p.g.Key, S = p.g.Sum(x => x.V) }));
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).OrderBy(p => p.g.Max(x => x.V)).ThenBy(p => p.z.Id).Select(p => new { p.g.Key, p.z.Name }));
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).Join(y, p => p.z.Id + 1, w => w.Id, (p, w) => new { p.g.Key, C = p.g.Count(), w.Name }));
        Native((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, G = g }).Join(y, p => p.Key, z => z.Id, (p, z) => new { p.Key, C = p.G.Count(), z.Name }));
        Native((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, G = g }).Where(p => p.G.Average(x => x.V) > 3).Select(p => new { p.Key, F = p.G.OrderBy(x => x.Id).First().N }));
        Native((q, y) => from g in q.GroupBy(x => new { x.K, M = x.V % 2 }) join z in y on g.Key.K equals z.Id where g.Count() > 1 || z.Id == 4 select new { g.Key.M, z.Name, n = g.Count() });
        // Rows of the other side that meet a group several times: its values are made once a group, before the join.
        Native((q, y) => q.GroupBy(x => x.K).Join(q, g => g.Key, z => z.K, (g, z) => new { g, z }).Where(p => p.g.Count() > 1).Select(p => new { p.z.Id, C = p.g.Count(), S = p.g.Sum(x => x.V) }));
        Native((q, y) => from x in q group x by x.K into g join z in q on g.Key equals z.K orderby g.Sum(v => v.V) descending, z.Id select new { z.Id, n = g.Count() });
        // Query syntax's `let` before the join holds the group beside its value.
        Native((q, y) => from x in q group x by x.K into g let s = g.Sum(v => v.V) join z in y on g.Key equals z.Id where s > 5 select new { z.Name, s, n = g.Count() });
    }

    /// <summary>
    /// A group held in a row whose elements are taken out after it (`from x in g`, `SelectMany(p => p.g)`), or read by a value
    /// that reads another row (`p.g.Count(x => x.V > p.z.Id)`): the rows of the source of its key. They were refused.
    /// </summary>
    [Fact]
    public void A_group_held_in_a_row_is_read_whole_after_it()
    {
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g));
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).Where(p => p.z.Id > 1).SelectMany(p => p.g, (p, x) => new { p.z.Name, x.Id }));
        Native((q, y) => from g in q.GroupBy(x => x.K) join z in y on g.Key equals z.Id from x in g select new { z.Name, x.Id, n = g.Count() });
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).Select(p => new { p.z.Name, C = p.g.Count(x => x.V > p.z.Id) }));
        Native((q, y) => from g in q.GroupBy(x => x.K) join z in y on g.Key equals z.Id where g.Any(x => x.Id == z.Id) select new { z.Name, M = g.Max(x => x.V + z.Id) });
        Native((q, y) => from g in q.GroupBy(x => new { x.K, M = x.V % 2 }) join z in y on g.Key.K equals z.Id from x in g select new { z.Name, g.Key.M, x.Id });
        Native((q, y) => q.GroupBy(x => x.K, x => x.V).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g, (p, v) => new { p.z.Name, v }));
        // A selection that keeps the group (as a let does) reads it where it is made, keys of nulls and NaNs too.
        Native((q, y) => q.GroupBy(x => x.O).Select(g => new { g.Key, G = g }).SelectMany(p => p.G.Where(x => x.V > p.G.Count()), (p, x) => new { p.Key, x.Id }));
        Native((q, y) => q.GroupBy(x => x.D).Select(g => new { g.Key, G = g }).SelectMany(p => p.G, (p, x) => new { p.Key, x.Id }));
        // A key of a record's members, and keys of one group as grouping has them (nulls, NaNs), joined by another value.
        Native((q, y) => q.GroupBy(x => new KeyRec(x.K, x.N)).Join(y, g => g.Key.K, z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g, (p, x) => new { p.z.Name, x.Id }));
        Native((q, y) => q.GroupBy(x => x.O).Join(y, g => g.Count(), z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g, (p, x) => new { p.z.Name, x.Id }));
        Native((q, y) => q.GroupBy(x => x.O).Join(y, g => g.Count(), z => z.Id, (g, z) => new { g, z }).Select(p => new { p.z.Name, C = p.g.Count(x => x.V > p.z.Id) }));
        Native((q, y) => q.GroupBy(x => x.D).Join(y, g => g.Count(), z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g, (p, x) => new { p.z.Name, x.Id }));
        Native((q, y) => q.GroupBy(x => x.D).Join(y, g => g.Count(), z => z.Id, (g, z) => new { g, z }).Select(p => new { p.z.Name, C = p.g.Count(x => x.V > p.z.Id) }));
        // Rows of the other side that meet a group several times.
        Native((q, y) => q.GroupBy(x => x.K).Join(q, g => g.Key, z => z.K, (g, z) => new { g, z }).SelectMany(p => p.g, (p, x) => new { Z = p.z.Id, x.Id }));
        Native((q, y) => q.GroupBy(x => x.K).Join(q, g => g.Key, z => z.K, (g, z) => new { g, z }).Select(p => new { p.z.Id, C = p.g.Count(x => x.V > p.z.V) }));
        // The rows of another group each time they are read.
        using (var shuffled = DataFrame.From<X>(Rows))
        using (var others = DataFrame.From<Y>(Names))
        {
            var refusal = Assert.Throws<PolarsPushdownException>(() =>
                shuffled.AsQueryable<X>().Shuffle().GroupBy(x => x.K).Join(others.AsQueryable<Y>(), g => g.Key, z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g).Select(x => x.Id).ToList());
            // It says why, and what to select instead.
            Assert.Contains("as Shuffle does", refusal.Message);
            Assert.Contains("Select what you read of the group first", refusal.Message);
        }
    }

    /// <summary>
    /// A join whose inner side is the groups of another query reads their key and aggregates, made once a group before the
    /// join; also where the result holds the group for the steps after it. It was refused.
    /// </summary>
    [Fact]
    public void A_join_of_the_groups_of_another_query()
    {
        Native((q, y) => y.Join(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z.Name, C = g.Count(), S = g.Sum(x => x.V) }));
        Native((q, y) => y.Join(q.GroupBy(x => x.K).Where(g => g.Count() > 1), z => z.Id, g => g.Key, (z, g) => new { z.Name, M = g.Max(x => x.V) }));
        Native((q, y) => y.Join(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z, g }).Where(p => p.g.Count() > 1).Select(p => new { p.z.Name, p.g.Key, F = p.g.OrderBy(x => x.Id).First().N }));
        Native((q, y) => from z in y join g in q.GroupBy(x => x.N) on z.Name equals g.Key select new { z.Id, n = g.Count(), m = g.Max(x => x.V) });
        Native((q, y) => from z in y join g in q.GroupBy(x => new { x.K, M = x.V % 2 }) on new { K = z.Id, M = 1 } equals g.Key orderby g.Sum(x => x.V) select new { z.Name, g.Key.K, n = g.Count() });
        // Rows of the outer side that meet a group several times.
        Native((q, y) => q.Join(q.GroupBy(x => x.K), x => x.K, g => g.Key, (x, g) => new { x.Id, n = g.Count(), s = g.Sum(v => v.V) }));
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        // A group taken whole: the rows of the source of its key.
        Native((q, y) => y.Join(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z, g }).SelectMany(p => p.g));
        // Operators over its rows taken out (`from x in g.Where(..)`), which may read the other side: those over the rows of its
        // key, for each row of the join. They were refused.
        Native((q, y) => from g in q.GroupBy(x => x.K) join z in y on g.Key equals z.Id from x in g.Where(x => x.V > 2) select new { z.Name, x.Id });
        Native((q, y) => from g in q.GroupBy(x => x.K) join z in y on g.Key equals z.Id from x in g.OrderByDescending(x => x.V).Take(1) select new { z.Name, x.Id });
        Native((q, y) => from g in q.GroupBy(x => x.K) join z in y on g.Key equals z.Id from x in g.Where(x => x.V > z.Id * 2).OrderBy(x => x.Id).Skip(1) select new { z.Name, x.Id });
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { g, z }).SelectMany(p => p.g.Where(x => x.O != null).Select(x => x.O), (p, o) => new { p.z.Name, o }));
        Native((q, y) => from g in q.GroupBy(x => x.N) join z in y on g.Key.Length equals z.Id from x in g.OrderBy(x => x.V).ThenByDescending(x => x.Id).Take(2) select new { g.Key, x.Id });
        Native((q, y) => from g in q.GroupBy(x => new { x.K, x.N }) join z in y on g.Key.K equals z.Id from x in g.Where(x => x.V > 1) select new { g.Key.N, z.Name, x.Id });
        // A left join: a group it leaves out is null, read where a test says it is there; elsewhere .NET fails, and so is it refused.
        Native((q, y) => y.LeftJoin(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z.Name, N = g == null ? 0 : g.Count(), M = g != null ? g.Max(x => x.V) : -1, Missing = g == null }));
        Native((q, y) => y.LeftJoin(q.GroupBy(x => x.K).Where(g => g.Count() > 1), z => z.Id, g => g.Key, (z, g) => new { z.Name, S = g == null ? (int?)null : g.Sum(x => x.V) }).Where(p => p.S != null));
        // In an inner join the group is there.
        Native((q, y) => y.Join(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z.Name, N = g == null ? 0 : g.Count(), There = g != null }));
        Assert.Contains("test it where it is read", Assert.Throws<PolarsPushdownException>(() =>
            names.AsQueryable<Y>().LeftJoin(rows.AsQueryable<X>().GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z.Name, N = g.Count() }).ToList()).Message);
        // A value of the group that reads the outer row: over the rows of the source with its key, for each row of the join
        // (it was refused).
        Native((q, y) => y.Join(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z.Name, C = g.Count(x => x.V > z.Id), S = g.Sum(x => x.V) }));
        Native((q, y) => q.GroupBy(x => x.K).Join(y, g => g.Key, z => z.Id, (g, z) => new { z.Name, M = g.Where(x => x.Id != z.Id).Max(x => (int?)x.V) }).Where(p => p.M != null));
    }

    /// <summary>
    /// The group join form of a left join of the groups of another query (`join g in groups on .. into gs from g in
    /// gs.DefaultIfEmpty()`), and a left join whose result holds the group for the clauses after it: a group the join leaves out
    /// is null, read where a test says it is there (`?:`, `&&`, `||`, in any clause). They were refused.
    /// </summary>
    [Fact]
    public void A_left_join_of_groups_in_the_group_join_form_and_held_for_later_clauses()
    {
        Native((q, y) => from z in y join g in q.GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() select new { z.Name, N = g == null ? 0 : g.Count() });
        Native((q, y) => y.GroupJoin(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, gs) => new { z, gs }).SelectMany(p => p.gs.DefaultIfEmpty(), (p, g) => new { p.z.Name, M = g != null ? g.Max(x => x.V) : -1 }));
        Native((q, y) => from z in y join g in q.GroupBy(x => x.K).Where(g => g.Count() > 1) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() where z.Id != 3 orderby z.Name select new { z.Name, S = g == null ? (int?)null : g.Sum(x => x.V), Missing = g == null, K = g != null ? g.Key : -1 });
        Native((q, y) => from z in y join g in q.GroupBy(x => new { x.K, x.N }) on new { K = z.Id, N = "b" } equals g.Key into gs from g in gs.DefaultIfEmpty() select new { z.Name, C = g == null ? 0 : g.Count() });
        Native((q, y) => from z in y join g in q.GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() let n = g == null ? 0 : g.Count() where n != 1 select new { z.Name, n });
        Native((q, y) => from z in y join g in q.GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() join h in q.GroupBy(x => x.V) on z.Id equals h.Key into hs from h in hs.DefaultIfEmpty() select new { z.Name, N = g == null ? 0 : g.Count(), M = h == null ? 0 : h.Count() });
        Native((q, y) => from z in y join g in q.GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() let k = g == null ? 0 : g.Key orderby k descending, z.Id select new { z.Name, k, M = g == null ? (int?)null : g.Max(x => x.O) });
        Native((q, y) => y.LeftJoin(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z, g }).Where(p => p.g == null || p.g.Count() > 1).OrderBy(p => p.z.Id).Select(p => new { p.z.Name, N = p.g != null && p.g.Count() > 2 ? 1 : 0 }));
        // The whole group beside its rows is read as a subquery, as for any group join.
        Native((q, y) => from z in y join g in q.GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() where z.Id > 1 select new { z.Name, N = gs.Count() });
        // Read where it may be null, a group fails in .NET; so is it refused, in any clause (a `where g != null` before is not known).
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        Assert.Contains("test it where it is read", Assert.Throws<PolarsPushdownException>(() =>
            (from z in names.AsQueryable<Y>() join g in rows.AsQueryable<X>().GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() orderby z.Id select new { z.Name, N = g.Count() }).ToList()).Message);
        Assert.Contains("test it where it is read", Assert.Throws<PolarsPushdownException>(() =>
            (from z in names.AsQueryable<Y>() join g in rows.AsQueryable<X>().GroupBy(x => x.K) on z.Id equals g.Key into gs from g in gs.DefaultIfEmpty() where g != null select new { z.Name, N = g.Count() }).ToList()).Message);
    }

    /// <summary>
    /// The rows of a left join's groups (`from x in xs.DefaultIfEmpty()`) beside a value of the whole group (`xs.Count()`): the
    /// outer rows with the matches of each, the group read as a subquery of them; a row without matches has an empty group.
    /// It was refused.
    /// </summary>
    [Fact]
    public void The_rows_of_a_left_join_read_their_group()
    {
        Native((q, y) => from z in y join x in q on z.Id equals x.K into xs from x in xs.DefaultIfEmpty() select new { z.Name, N = xs.Count(), I = x == null ? 0 : x.Id });
        Native((q, y) => from z in y join x in q on z.Id equals x.K into xs from x in xs.DefaultIfEmpty() where xs.Count() != 2 select new { z.Id, S = xs.Sum(v => v.V), D = xs.DefaultIfEmpty().Count() });
        Native((q, y) => from z in y join x in q.Where(x => x.V > 2) on z.Id equals x.K into xs from x in xs.DefaultIfEmpty() orderby xs.Count() descending, z.Id select new { z.Name, M = xs.Max(v => (int?)v.V) });
        // A list made of the group stays a list of the row.
        Native((q, y) => from z in y join x in q on z.Id equals x.K into xs from x in xs select new { z.Name, x.Id, Ids = xs.Select(v => v.Id).ToList() });
        Native((q, y) => from z in y join x in q on z.Id equals x.K into xs from x in xs where x.V > 2 select new { z.Name, x.Id, Ids = xs.Select(v => v.Id).ToList() });
        Same((q, y) => (from z in y join x in q on z.Id equals x.K into xs from x in xs select new { z.Name, x.Id, All = xs.ToList() }).ToList());
    }

    /// <summary>
    /// A grouping after a group join whose key or elements read the group (`group new { x.Id, n = ks.Count() } by x.K`), and an
    /// element of each row that holds a subquery: the value is made beside the row first, then the rows are grouped. Both
    /// were refused without a reason.
    /// </summary>
    [Fact]
    public void A_grouping_reads_the_group_of_a_join_and_subqueries()
    {
        Native((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks group new { x.Id, n = ks.Count() } by x.K into h select new { h.Key, S = h.Sum(e => e.n) });
        Native((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group new { x.Id, n = ks.Count() } by x.K into h select new { h.Key, S = h.Sum(e => e.n) });
        Native((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks group x.Id by ks.Count() into h select new { h.Key, C = h.Count() });
        Native((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x.Id by ks.Count() into h select new { h.Key, C = h.Count() });
        Native((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let n = ks.Count() group n by x.K into h select new { h.Key, S = h.Sum() });
        Native((q, y) => q.GroupBy(x => x.K, x => y.Count(z => z.Id <= x.V)).Select(h => new { h.Key, S = h.Sum() }));
        Native((q, y) => q.GroupBy(x => y.Count(z => z.Id <= x.K), x => x.V).Select(h => new { h.Key, S = h.Sum() }));
        Native((q, y) => q.GroupBy(x => x.K, x => y.Count(z => z.Id <= x.V), (k, vs) => new { k, S = vs.Sum() }));
        Native((q, y) => q.GroupBy(x => y.Count(z => z.Id <= x.K), x => x.V, (k, vs) => new { k, S = vs.Sum() }));
        Native((q, y) => q.GroupBy(x => y.Count(z => z.Id <= x.K)).Select(h => new { h.Key, C = h.Count() }));
        // Groups as the result.
        Same((q, y) => q.GroupBy(x => x.K, x => y.Count(z => z.Id <= x.V)).ToList());
        Same((q, y) => q.GroupBy(x => y.Count(z => z.Id <= x.K)).ToList());
    }

    /// <summary>
    /// A grouping right after a group join (`join .. into ks` with no `from k in ks`), also after a `let`, whose key or elements
    /// read the group: the outer rows grouped by those values. It was refused with an internal reason ("Failed projection
    /// bindings"); the rows grouped whole stay refused, with what to group instead.
    /// </summary>
    [Fact]
    public void A_grouping_after_a_group_join_reads_its_group()
    {
        Native((q, y) => from z in y join x in q on z.Id equals x.K into ks group new { z.Id, n = ks.Count() } by z.Name.Length into h orderby h.Key select new { h.Key, S = h.Sum(t => t.n) });
        Native((q, y) => from z in y join x in q on z.Id equals x.K into ks let n = ks.Count(x => x.V > 2) group new { z.Id, n } by z.Name.Length into h orderby h.Key select new { h.Key, S = h.Sum(t => t.n), M = h.Max(t => t.Id) });
        Native((q, y) => from z in y join x in q on z.Id equals x.K into ks where ks.Any() group z.Name by ks.Count() into h orderby h.Key select new { h.Key, C = h.Count() });
        Native((q, y) => y.GroupJoin(q, z => z.Id, x => x.K, (z, ks) => new { z, ks }).GroupBy(t => t.z.Name.Length, t => t.ks.Sum(x => x.V)).OrderBy(h => h.Key).Select(h => new { h.Key, S = h.Sum() }));
        Native((q, y) => y.GroupJoin(q, z => z.Id, x => x.K, (z, ks) => new { z, ks }).GroupBy(t => t.z.Name.Length, t => t.ks.Count(), (k, ns) => new { k, S = ns.Sum() }).OrderBy(p => p.k));
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        var whole = Assert.Throws<PolarsPushdownException>(() => names.AsQueryable<Y>().GroupJoin(rows.AsQueryable<X>(), z => z.Id, x => x.K, (z, ks) => new { z, ks })
            .GroupBy(t => t.z.Name.Length).Select(h => new { h.Key, S = h.Sum(t => t.ks.Count()) }).ToList());
        Assert.Contains("are not grouped whole", whole.Message);
    }

    /// <summary>
    /// A count (the engine's u32) in a choice with a literal (`g == null ? 0 : g.Count()`), read into an object a set operation
    /// compares: the object's int, as a count read directly is. The engine failed ("datatypes of join keys don't match").
    /// </summary>
    [Fact]
    public void A_count_in_a_choice_is_of_its_declared_type()
    {
        Native((q, y) => q.GroupBy(x => x.K).Select(g => new { Id = g.Key, n = g.Count() }).Select(p => new { p.Id, G = new Two(p.Id, p.Id == 0 ? 0 : p.n) }).Except(y.Select(z => new { z.Id, G = (Two)null })));
        Native((q, y) => q.GroupBy(x => x.K).Select(g => Tuple.Create(g.Key, g.Count())).Select(p => new { Id = p.Item1, G = new Two(p.Item1, p.Item1 == 0 ? 0 : p.Item2) }).Except(y.Select(z => new { z.Id, G = (Two)null })));
        Native((q, y) => y.LeftJoin(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z, n = g == null ? 0 : g.Count() }).Select(p => new { p.z.Id, G = new Two(p.z.Id, p.n) }).Except(y.Select(z => new { z.Id, G = (Two)null })));
        Native((q, y) => y.LeftJoin(q.GroupBy(x => x.K), z => z.Id, g => g.Key, (z, g) => new { z, n = g != null ? g.Count() : -1 }).Select(p => new { p.z.Id, G = new Two(p.z.Id, p.n) }).Intersect(y.Select(z => new { z.Id, G = new Two(z.Id, -1) })));
    }
}
