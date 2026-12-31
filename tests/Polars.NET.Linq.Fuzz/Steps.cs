using System.Collections;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.NET.Linq.Fuzz;

public enum Level { Low = 0, High = 5, Mid = 2 }

public record Sale(int Id, int K, int? N, double D, double? F, string S, string? T, Level E, bool B, DateOnly Day);
public record Shop(int Id, string Name, int? W);
public record Pair(int A, string? B);
public record Loose(int? A, string? B);
public record Side(Sale A, Shop? B);
public record Rec(int Id, int? A, string? B, double C, Pair? P);

/// <summary>
/// Chains of steps that are no relational algebra: positions, slices, steps over groups and their elements, pairs within a group,
/// keys that may be missing, objects a condition chooses, By operators, Zip, Chunk. Compared with LINQ to Objects element by element,
/// in order. A failure is made smaller by leaving out steps and rows. Usage: <c>steps &lt;seed&gt; &lt;count&gt; [show-refused]</c>, or
/// <c>steps-each &lt;seed&gt; &lt;times&gt; [show-refused]</c> for every shape alone, over other data each time.
/// </summary>
public static class Steps
{
    private sealed record Step(string Name, Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, IQueryable<Sale>> Run);
    private sealed record End(string Name, Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, object?> Run)
    {
        /// <summary>The same with a step fewer.</summary>
        public Func<IEnumerable<End>> Fewer { get; init; } = static () => [];
    }
    private sealed record Data(Sale[] Rows, Sale[] Others, Shop[] Shops);

    private static Step S(Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, IQueryable<Sale>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(q, o, y) => ".Length..], run);
    private static End T(Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, object?> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(q, o, y) => ".Length..], run);

    private static readonly Sale Extra = new(99, 2, null, 0.5, null, "x", null, Level.Mid, true, new(2024, 2, 29));

    private static readonly Step[] RowSteps =
    [
        S((q, o, y) => q.Where(x => x.K > 1)), S((q, o, y) => q.Where(x => x.N == null || x.N > 2)), S((q, o, y) => q.Where(x => x.D.Equals(x.D) && x.B)),
        S((q, o, y) => q.Where(x => x.T != null && x.T.CompareTo(x.S) >= 0)), S((q, o, y) => q.Where(x => x.K.CompareTo(2) <= 0)), S((q, o, y) => q.Where(x => object.Equals(x.F, x.D))),
        S((q, o, y) => q.Where(x => (x.T ?? x.S).Length == 1)), S((q, o, y) => q.Where(x => x.E != Level.High)), S((q, o, y) => q.Where(x => x.Day >= new DateOnly(2024, 1, 31))),
        S((q, o, y) => q.Where((x, i) => i % 3 != 1)), S((q, o, y) => q.Where((x, i) => x.K + i > 3)), S((q, o, y) => q.Select((x, i) => new { x, i }).Where(p => p.i > 1).Select(p => p.x)),
        S((q, o, y) => q.OrderBy(x => x.K)), S((q, o, y) => q.OrderByDescending(x => x.N).ThenBy(x => x.S)), S((q, o, y) => q.OrderBy(x => x.D).ThenByDescending(x => x.Id)), S((q, o, y) => q.OrderBy(x => x.T).ThenByDescending(x => x.F)),
        S((q, o, y) => q.OrderBy(x => x.E).ThenBy(x => x.Day)), S((q, o, y) => q.OrderBy(x => x.N == null).ThenBy(x => x.N)), S((q, o, y) => q.OrderByDescending(x => x.B).ThenBy(x => x.T ?? "m")),
        S((q, o, y) => q.Take(7)), S((q, o, y) => q.Skip(2)), S((q, o, y) => q.TakeLast(6)), S((q, o, y) => q.SkipLast(1)), S((q, o, y) => q.Take(1..^1)), S((q, o, y) => q.Take(^5..)),
        S((q, o, y) => q.TakeWhile(x => x.K < 4)), S((q, o, y) => q.SkipWhile(x => x.N != null)), S((q, o, y) => q.TakeWhile((x, i) => i < 8 || x.B)), S((q, o, y) => q.SkipWhile((x, i) => i < 2)),
        S((q, o, y) => q.Reverse()), S((q, o, y) => q.Distinct()), S((q, o, y) => q.DistinctBy(x => x.K)), S((q, o, y) => q.DistinctBy(x => new { x.N, x.B })), S((q, o, y) => q.DistinctBy(x => x.D)), S((q, o, y) => q.DistinctBy(x => x.T)),
        S((q, o, y) => q.Append(Extra)), S((q, o, y) => q.Prepend(Extra)), S((q, o, y) => q.DefaultIfEmpty(Extra)), S((q, o, y) => q.Concat(o)), S((q, o, y) => q.Union(o)), S((q, o, y) => q.Intersect(o)), S((q, o, y) => q.Except(o)),
        S((q, o, y) => q.UnionBy(o, x => x.K)), S((q, o, y) => q.ExceptBy(o.Select(z => z.N), x => x.N)), S((q, o, y) => q.IntersectBy(o.Select(z => z.T), x => x.T)), S((q, o, y) => q.ExceptBy(o.Select(z => z.D), x => x.D)),
        S((q, o, y) => q.Where(x => o.Any(z => z.N == x.N && z.Id != x.Id))), S((q, o, y) => q.Where(x => !o.Any(z => z.D.Equals(x.D)))), S((q, o, y) => q.Where(x => o.Count(z => z.K == x.K) > 1)), S((q, o, y) => q.Where(x => y.Select(k => k.W).Contains(x.N))),
        S((q, o, y) => from x in q from z in o.Where(z => z.K == x.K).OrderByDescending(z => z.Id).Take(1) select z), S((q, o, y) => from x in q join k in y on x.K equals k.Id select x), S((q, o, y) => from x in q from k in y where k.Id == x.N select x),
        S((q, o, y) => from x in q join k in y on x.N equals k.W into ks where ks.Any() select x), S((q, o, y) => from x in q join k in y on x.K equals k.Id into ks from k in ks.DefaultIfEmpty() where k == null || k.W != null select x),
        S((q, o, y) => q.GroupBy(x => x.K).SelectMany(g => g)), S((q, o, y) => q.GroupBy(x => x.N).SelectMany(g => g.OrderBy(x => x.S).ThenBy(x => x.Id).Take(2))), S((q, o, y) => q.GroupBy(x => x.T).SelectMany(g => g.Skip(1))),
        S((q, o, y) => from g in q.GroupBy(x => x.K) from x in g where x.Id == g.Max(z => z.Id) select x), S((q, o, y) => from g in q.GroupBy(x => x.D) from x in g where g.Count() > 1 select x), S((q, o, y) => from g in q.GroupBy(x => x.K) from x in g where !g.Any(z => z.D > x.D) select x),
        S((q, o, y) => q.GroupBy(x => x.E).Select(g => g.OrderByDescending(x => x.Id).First())), S((q, o, y) => q.GroupBy(x => new { x.B, x.N }).Select(g => g.Last())), S((q, o, y) => q.GroupBy(x => x.K).OrderByDescending(g => g.Count()).ThenBy(g => g.Key).Take(2).SelectMany(g => g)),
        S((q, o, y) => q.GroupBy(x => x.S).Where(g => g.Sum(x => x.K) > 3).Select(g => g.MinBy(x => x.Id)!)), S((q, o, y) => q.Select(x => new Sale(x.Id, x.K + 1, x.N, x.D, x.F, x.S, x.T, x.E, x.B, x.Day))), S((q, o, y) => q.Select(x => new Sale(x.Id, x.K, x.N ?? -1, x.D, x.F, x.S + "!", x.S, x.E, !x.B, x.Day))),
        S((q, o, y) => q.Index().Where(p => p.Index % 2 == 0).Select(p => p.Item)), S((q, o, y) => q.Zip(o, (x, z) => x)), S((q, o, y) => q.Zip(o).Where(p => p.First.K >= p.Second.K).Select(p => p.Second)),
        S((q, o, y) => q.Select(x => new { x, w = x.K * 2 }).OrderBy(p => p.w).Select(p => p.x)), S((q, o, y) => q.Select(x => x.B ? x : null).Where(x => x != null).Select(x => x!)), S((q, o, y) => q.OfType<Sale>()), S((q, o, y) => q.Cast<Sale>()),
    ];

    private static readonly End[] Ends = [.. Plain(),
        .. Groups(x => x.K), .. Groups(x => x.N), .. Groups(x => x.D), .. Groups(x => x.F), .. Groups(x => x.T), .. Groups(x => x.E), .. Groups(x => x.B), .. Groups(x => x.Day), .. Groups(x => x.K % 2 == 0 ? x.T : null),
        .. Groups(x => new { x.B, x.N }), .. Groups(x => new { x.T, Big = x.D > 1 }), .. Groups(x => new Pair(x.K, x.T)), .. Groups(x => new Loose(x.N, x.T)), .. Groups(x => new { P = new Loose(x.N, null), x.K }), .. Groups(x => ValueTuple.Create(x.K, x.B)), .. Sides(), .. Lookups()];

    /// <summary>
    /// ToLookup over the rows a chain leaves (Polars' extension reads its keys and elements itself); LINQ to Objects' side is
    /// Enumerable.ToLookup, which Polars' extension would catch too.
    /// </summary>
    private static End[] Lookups() =>
    [
        T((q, o, y) => Look(q, x => x.K, x => x)), T((q, o, y) => Look(q, x => x.N, x => x.T)), T((q, o, y) => Look(q, x => x.T, x => x.Id)),
        T((q, o, y) => Look(q, x => new { x.B, x.E }, x => x.D)), T((q, o, y) => Look(q, x => x.F, x => x.Day)), T((q, o, y) => Look(q, x => x.Day, x => new { x.Id, x.N })),
        T((q, o, y) => Look(q, x => x, x => x.Id)), T((q, o, y) => Look(q, x => x.K % 2 == 0 ? x.T : null, x => 1)), T((q, o, y) => Look(q, x => new Loose(x.N, x.T), x => x.Id)),
        T((q, o, y) => Look(q, x => x.E, x => x)), T((q, o, y) => Look(q, x => x.D, x => new Pair(x.K, x.T))),
    ];

    private static object Look<TKey, TElement>(IQueryable<Sale> q, Expression<Func<Sale, TKey>> key, Expression<Func<Sale, TElement>> element) =>
        (q is EnumerableQuery ? q.AsEnumerable().ToLookup(key.Compile(), element.Compile()) : q.ToLookup(key, element)).ToList();

    private static End[] Plain() =>
    [
        T((q, o, y) => q), T((q, o, y) => q.Count()), T((q, o, y) => q.LongCount(x => x.N == null)), T((q, o, y) => q.Any(x => x.K > 3)), T((q, o, y) => q.All(x => x.T != "a")), T((q, o, y) => q.First()), T((q, o, y) => q.FirstOrDefault(x => x.K == 3)),
        T((q, o, y) => q.Last()), T((q, o, y) => q.LastOrDefault(x => x.B)), T((q, o, y) => q.ElementAt(1)), T((q, o, y) => q.ElementAtOrDefault(4)), T((q, o, y) => q.ElementAt(^2)), T((q, o, y) => q.Single(x => x.Id == 3)), T((q, o, y) => q.SingleOrDefault(x => x.Id == 3)),
        T((q, o, y) => q.Min(x => x.D)), T((q, o, y) => q.Max(x => x.F)), T((q, o, y) => q.Max(x => x.T)), T((q, o, y) => q.Sum(x => x.N)), T((q, o, y) => q.Average(x => x.N)), T((q, o, y) => q.Min(x => x.Day)), T((q, o, y) => q.Max(x => x.E)), T((q, o, y) => q.MinBy(x => x.D)), T((q, o, y) => q.MaxBy(x => x.N)), T((q, o, y) => q.MaxBy(x => x.T)), T((q, o, y) => q.MinBy(x => x.F)),
        T((q, o, y) => q.Contains(Extra)), T((q, o, y) => q.SequenceEqual(o)), T((q, o, y) => q.CountBy(x => x.K)), T((q, o, y) => q.CountBy(x => new { x.B, x.E })), T((q, o, y) => q.AggregateBy(x => x.K, 0, (a, x) => a + x.Id)), T((q, o, y) => q.Index()), T((q, o, y) => q.Index().Select(p => new { p.Index, p.Item.S })),
        T((q, o, y) => q.Chunk(3)), T((q, o, y) => q.Chunk(4).Select(c => c.Length)), T((q, o, y) => q.Zip(o)), T((q, o, y) => q.Zip(y, (x, k) => new { x.Id, k.Name, k.W })), T((q, o, y) => q.Zip(o, y)), T((q, o, y) => q.Select(x => x.N).Distinct().Order()), T((q, o, y) => q.Select(x => x.D).Distinct().OrderDescending()), T((q, o, y) => q.Select(x => x.F).Where(v => v != null).Reverse()),
        T((q, o, y) => q.Select(x => x.T).DefaultIfEmpty("none")), T((q, o, y) => q.Select(x => x.N).DefaultIfEmpty().Max()), T((q, o, y) => q.Select(x => x.S).Append("z").Prepend(null).Skip(1)), T((q, o, y) => q.Select(x => x.K).Union(o.Select(z => z.K)).Sum()), T((q, o, y) => q.Select(x => x.N).Except(o.Select(z => z.N))), T((q, o, y) => q.Select(x => x.D).Intersect(o.Select(z => z.D))), T((q, o, y) => q.Select(x => x.T).Concat(o.Select(z => z.S)).Distinct().Count()),
        T((q, o, y) => q.Select((x, i) => new { i, x.Id, P = i * x.K })), T((q, o, y) => q.Select(x => new { x.Id, A = x.K > 2 ? new Pair(x.K, x.T) : null })), T((q, o, y) => q.Select(x => new { x.Id, A = x.K > 2 ? new Loose(x.N, x.T) : null }).Where(p => p.A != null).Select(p => new { p.Id, p.A!.A, p.A.B })), T((q, o, y) => q.Select(x => x.K > 2 ? new Pair(x.K, x.T) : null)), T((q, o, y) => q.Select(x => x.K > 2 ? new Loose(x.N, x.T) : null)),
        T((q, o, y) => q.Select(x => x.N == null ? null : new Pair(x.N.Value, x.T)).Distinct()), T((q, o, y) => q.Select(x => new { x.Id, A = (x.B ? new Pair(1, x.S) : new Pair(x.K, "n")).B })), T((q, o, y) => q.Select(x => new Pair(x.K, x.T)).Distinct().OrderBy(p => p.A).ThenBy(p => p.B)), T((q, o, y) => q.Select(x => new Loose(x.N, null)).Union(o.Select(z => new Loose(z.N, z.T)))), T((q, o, y) => q.Select(x => new Pair(x.K, x.S)).Contains(new Pair(2, "a"))),
        T((q, o, y) => q.Select(x => new { x.Id, E = x.F.Equals(x.D), C = x.D.CompareTo(1.0), O = object.Equals(x.N, x.K), G = x.E.CompareTo(Level.Mid), H = x.Day.CompareTo(new DateOnly(2024, 1, 31)) })), T((q, o, y) => from x in q let w = x.K * 2 let v = new { w, x.T } where v.w > 2 orderby v.T, x.Id select new { v, x.Id }), T((q, o, y) => from x in q let m = o.Where(z => z.K == x.K).Max(z => (int?)z.Id) orderby m descending, x.Id select new { x.Id, m }),
        T((q, o, y) => q.Select(x => new { x.Id, First = o.Where(z => z.K == x.K).OrderBy(z => z.D).ThenBy(z => z.Id).FirstOrDefault() })), T((q, o, y) => q.Select(x => new { x.Id, C = q.Count(z => z.K == x.K && z.D > x.D), E = q.Count(z => z.N == x.N && z.F <= x.F), O = o.Count(z => z.K == x.K && z.K < x.K) })), T((q, o, y) => q.Select(x => new { x.Id, L = o.Where(z => z.K == x.K).Select(z => z.Id).ToList() })), T((q, o, y) => from x in q from k in y.Where(k => k.Id > x.K).DefaultIfEmpty() select new { x.Id, N = k == null ? "-" : k.Name }), T((q, o, y) => from x in q from z in o where z.K == x.K && z.Id != x.Id select new { x.Id, Z = z.Id }),
        T((q, o, y) => q.GroupJoin(y, x => x.N, k => k.W, (x, ks) => new { x.Id, C = ks.Count(), M = ks.Min(k => k.Name) })), T((q, o, y) => q.LeftJoin(y, x => x.K, k => k.Id, (x, k) => new { x.Id, k })), T((q, o, y) => q.RightJoin(y, x => x.K, k => k.Id, (x, k) => new { x, k.Name })), T((q, o, y) => q.Select(x => x.K).Aggregate((a, b) => a + b)), T((q, o, y) => q.ToDictionary(x => x.Id, x => x.S).OrderBy(p => p.Key)), T((q, o, y) => q.ToLookup(x => x.K)),
        T((q, o, y) => q.GroupBy(x => x.K, x => x.D).SelectMany(g => g.Where(v => g.Count(w => w > v) == 0), (g, v) => new { g.Key, v })), T((q, o, y) => from g in q.GroupBy(x => x.T, x => new { x.Id, W = x.K * 2 }) from a in g from b in g where a.Id < b.Id select new { g.Key, a.W, B = b.Id }), T((q, o, y) => q.GroupBy(x => x.K, (k, e) => new { k, n = e.Count(), f = e.First().S })), T((q, o, y) => q.GroupBy(x => x.K, x => x.N, (k, e) => new { k, s = e.Sum(), c = e.Count(v => v == null) })),
    ];

    /// <summary>What reads the groups of one key.</summary>
    private static End[] Groups<K>(System.Linq.Expressions.Expression<Func<Sale, K>> key, [CallerArgumentExpression(nameof(key))] string name = "")
    {
        End G(Func<IQueryable<IGrouping<K, Sale>>, object?> run, [CallerArgumentExpression(nameof(run))] string over = "") => new($"q.GroupBy({name}) -> {over["g => ".Length..]}", (q, _, _) => run(q.GroupBy(key)));
        return
        [
            G(g => g), G(g => g.Count()), G(g => g.Select(h => h.Key)), G(g => g.Select(h => new { h.Key, N = h.Count(), S = h.Sum(x => x.K), M = h.Max(x => x.D) })), G(g => g.Select(h => new { h.Key, A = h.Average(x => x.N), B = h.Min(x => x.T), C = h.Any(x => x.B), D = h.All(x => x.N != null) })),
            G(g => g.Select(h => new { h.Key, F = h.First().Id, L = h.Last().S, O = h.OrderBy(x => x.D).ThenBy(x => x.Id).First().T, X = h.MaxBy(x => x.Id)!.N })), G(g => g.Select(h => new { h.Key, L = h.Where(x => x.K > 1).OrderByDescending(x => x.Id).Select(x => x.S).Take(2).ToList() })), G(g => g.Select(h => new { h.Key, L = h.Select(x => x.K).Distinct().Count(), J = string.Join(",", h.Select(x => x.S)) })),
            G(g => g.Where(h => h.Key != null).Select(h => new { h.Key, N = h.Count() })), G(g => g.Select(h => new { M = h.Key == null, N = h.Count(x => x.K > 2) })), G(g => g.Where(h => h.Count() > 1).OrderByDescending(h => h.Sum(x => x.K)).ThenBy(h => h.Min(x => x.Id)).Select(h => new { h.Key, N = h.Count() })), G(g => g.OrderBy(h => h.Min(x => x.Id)).Skip(1).Take(2).Select(h => h.Key)),
            G(g => g.OrderByDescending(h => h.Count()).ThenBy(h => h.Min(x => x.Id)).Take(2)), G(g => g.Reverse().Select(h => new { h.Key, N = h.Max(x => x.Id) })), G(g => g.TakeWhile(h => h.Count() < 3).Select(h => h.Key)), G(g => g.SkipWhile(h => h.Any(x => x.B)).Select(h => new { h.Key, N = h.Count() })), G(g => g.Where((h, i) => i % 2 == 0).Select(h => new { h.Key, S = h.Sum(x => x.Id) })), G(g => g.Select((h, i) => new { i, h.Key, N = h.Count() })), G(g => g.DistinctBy(h => h.Count()).Select(h => h.Key)), G(g => g.Index().Select(p => new { p.Index, N = p.Item.Count() })),
            G(g => g.First(h => h.Count() > 1).Count()), G(g => g.FirstOrDefault(h => h.Key == null)), G(g => g.Any(h => h.Count() > 2)), G(g => g.Max(h => h.Count())), G(g => g.Sum(h => h.Max(x => x.K))), G(g => g.Count(h => h.Any(x => x.N == null))), G(g => g.MaxBy(h => h.Count())!.Key), G(g => g.All(h => h.Min(x => x.K) > 0)), G(g => g.Last().Key), G(g => g.ElementAt(1).Count()),
            G(g => from h in g from x in h select new { h.Key, x.Id }), G(g => from h in g from x in h where x.Id == h.Min(z => z.Id) select new { h.Key, x, n = h.Count() }), G(g => from h in g from x in h orderby h.Count() descending, x.Id select new { x.Id, M = h.Max(z => z.D) }), G(g => from h in g let m = h.Max(z => z.K) from x in h where x.K == m select new { m, x.Id, h.Key }), G(g => from h in g from a in h from b in h where a.Id < b.Id select new { h.Key, A = a.Id, B = b.Id }), G(g => from h in g from a in h from b in h.Where(b => b.K > a.K).DefaultIfEmpty() select new { A = a.Id, B = b == null ? -1 : b.Id }),
            G(g => from h in g from x in h select new { x.Id, R = h.Count(z => z.D > x.D), P = h.Where(z => z.Id < x.Id).Max(z => (int?)z.K) }), G(g => from h in g from x in h where h.Count(z => z.K > x.K) < 2 orderby x.Id select new { x.Id, h.Key }), G(g => g.SelectMany(h => h.Where(x => !h.Any(z => z.Id > x.Id)))), G(g => g.SelectMany(h => h.OrderBy(x => x.T).ThenBy(x => x.Id).Take(2), (h, x) => new { h.Key, x.T })), G(g => g.SelectMany(h => h.Select(x => new { x.Id, N = h.Count() }))), G(g => g.SelectMany(h => h.TakeLast(1)).Count()), G(g => g.SelectMany(h => h.Skip(1)).OrderBy(x => x.Id).Select(x => x.Id)),
            G(g => g.Select(h => new { h.Key, Of = new { N = h.Count(), T = h.Max(x => x.T) } }).OrderBy(p => p.Of.N).ThenBy(p => p.Of.T)), G(g => g.Select(h => new { h.Key, P = h.Count() > 1 ? new Pair(h.Count(), h.Min(x => x.S)) : null }).Where(p => p.P == null || p.P.A > 2)), G(g => g.Select(h => h.Count() > 1 ? h.OrderBy(x => x.D).ThenBy(x => x.Id).First() : null)), G(g => g.Select(h => h.Where(x => x.K > 2).FirstOrDefault())), G(g => g.Select(h => h.Where(x => x.K > 2).FirstOrDefault() ?? h.First())), G(g => g.Select(h => new { h.Key, N = h.Count() }).GroupBy(p => p.N).Select(h => new { h.Key, C = h.Count() })),
            G(g => g.Select(h => new { h.Key, G = h.GroupBy(x => x.B).Count(), C = h.CountBy(x => x.S).Count() })), G(g => g.Select(h => new { h, N = h.Count() }).Where(p => p.N > 1).Select(p => new { p.h.Key, p.N })), G(g => g.Select(h => new { h, N = h.Count() })), G(g => g.Select(h => new { h.Key, N = h.Count() }).Concat(g.Select(h => new { h.Key, N = -1 }))), G(g => g.Select(h => new { h.Key, N = h.Count() }).Distinct()), G(g => g.Select(h => new { h.Key, N = h.Count() }).Contains(null!)),
            // Leftovers, 2026-12-15: a group's own elements, pairs, and orders by a count within the group.
            G(g => g.Select(h => new { h.Key, C = h.Contains(h.First()), M = h.Contains(new Sale(-1, 0, null, 0, null, "", null, Level.Low, false, default)) })),
            G(g => g.SelectMany(h => h.SelectMany(a => h), (h, b) => new { h.Key, b.Id })),
            G(g => g.Select(h => new { h.Key, Ids = h.OrderBy(x => h.Count(z => z.K > x.K)).ThenBy(x => x.Id).Select(x => x.Id).ToList() })),
            G(g => from h in g from x in h orderby h.Count(z => z.D > x.D), x.Id select new { h.Key, x.Id }),
            G(g => g.Select(h => new { h.Key, Ids = h.Where(x => x.D > h.Average(z => z.D)).Select(x => x.Id).ToList() })),
            G(g => g.Select(h => new { h.Key, F = h.Where(x => x.K == h.Max(z => z.K)).OrderBy(x => x.Id).First().Id, O = h.OrderBy(x => x.K - h.Min(z => z.K)).ThenBy(x => x.Id).Select(x => x.Id).ToList() })),
            G(g => g.SelectMany(h => h.SelectMany(a => h.Where(b => b.K > a.K), (a, b) => new { A = a.Id, B = b.Id }))),
            G(g => from h in g from x in h select new { x.Id, A = h.Count(z => z.K > x.K), B = h.Count(z => z.D <= x.D), C = h.Count(z => x.F < z.F), E = h.Count(z => z.Day >= x.Day) }),
            G(g => g.Select(h => new { h.Key, S = h.Sum(x => h.Count(z => z.D < x.D)), W = h.Where(x => h.Count(z => z.K >= x.K) * 2 > h.Count()).Select(x => x.Id).ToList() })),
        ];
    }

    /// <summary>Rows beside a shop that may be missing, which is then a key, an object or tested.</summary>
    private static End[] Sides()
    {
        static End J(Func<IQueryable<Side>, object?> run, [CallerArgumentExpression(nameof(run))] string over = "") => new($"q.LeftJoin(y) -> {over["j => ".Length..]}", (q, _, y) => run(from x in q join k in y on x.K equals k.Id into ks from k in ks.DefaultIfEmpty() select new Side(x, k)));
        return
        [
            J(j => j), J(j => j.Where(p => p.B == null).Select(p => p.A.Id)), J(j => j.Select(p => p.B)), J(j => j.Select(p => p.B).Distinct()), J(j => j.Select(p => new { p.A.Id, N = p.B == null ? null : new Pair(p.B.Id, p.B.Name) })), J(j => j.Select(p => new { p.A.Id, S = p.B ?? new Shop(0, "-", null) })), J(j => j.Select(p => (p.B ?? new Shop(0, "-", null)).Name)), J(j => j.OrderBy(p => p.B == null).ThenByDescending(p => p.A.Id).Select(p => new { p.A.Id, p.B })),
            J(j => j.GroupBy(p => p.B)), J(j => j.GroupBy(p => p.B).Select(g => new { g.Key, N = g.Count() })), J(j => j.GroupBy(p => p.B).Where(g => g.Key != null).Select(g => new { g.Key!.Name, M = g.Max(p => p.A.Id) })), J(j => j.GroupBy(p => new { p.B, Own = p.A.B }).Select(g => new { g.Key, N = g.Count() })), J(j => j.GroupBy(p => p.B, p => p.A.Id).Select(g => new { W = g.Key == null ? -1 : g.Key.Id, S = g.Sum() })), J(j => from g in j.GroupBy(p => p.B) from a in g from b in g where a.A.Id < b.A.Id select new { g.Key, A = a.A.Id, B = b.A.Id }),
            J(j => j.GroupBy(p => p.A.N).Select(g => new { g.Key, C = g.Count(p => p.B != null), F = g.OrderBy(p => p.A.Id).First().B })), J(j => j.DistinctBy(p => p.B).Select(p => p.A.Id)), J(j => j.DistinctBy(p => new { p.B, Own = p.A.B }).Select(p => p.A.Id)), J(j => j.CountBy(p => p.B == null).OrderBy(p => p.Key)), J(j => j.Count(p => p.B == null)), J(j => j.First(p => p.B == null).A), J(j => j.Any(p => p.B != null && p.B.W == null)), J(j => j.Skip(1).Take(5).Reverse()), J(j => j.Select((p, i) => new { i, p.B })), J(j => j.MaxBy(p => p.A.Id)),
            // Leftovers, 2026-12-15: an object a coalesce makes, joins on a shop that may be missing, rows grouped by themselves.
            J(j => from p in j let m = p.B ?? new Shop(-1, "none", null) select new { p.A.Id, m.Name, m.W }),
            J(j => from p in j let m = p.B ?? new Shop(p.A.K, "made", p.A.N) where m.W != null select new { p.A.Id, m }),
            J(j => from a in j join b in j on a.B equals b.B select new { A = a.A.Id, B = b.A.Id }),
            // A composite key with a null never matches (docs, linq.md): only rows with a shop.
            J(j => from a in j where a.B != null join b in j on new { a.B, a.A.K } equals new { b.B, b.A.K } select new { A = a.A.Id, B = b.A.Id }),
            J(j => j.Where(p => p.B != null && p.A.K > 1).GroupBy(p => p).Select(g => new { g.Key.A.Id, N = g.Count() })),
            J(j => j.Select(p => new { p.A.K, p.B }).GroupBy(p => p).Select(g => new { g.Key.K, g.Key.B, N = g.Count() })),
        ];
    }

    private sealed record Made(string Name, Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, IQueryable<Rec>> Run);
    private sealed record RecStep(string Name, Func<IQueryable<Rec>, IQueryable<Rec>, IQueryable<Rec>> Run);
    private sealed record RecEnd(string Name, Func<IQueryable<Rec>, IQueryable<Rec>, object?> Run);

    private static Made M(Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, IQueryable<Rec>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(q, o, y) => ".Length..], run);
    private static RecStep V(Func<IQueryable<Rec>, IQueryable<Rec>, IQueryable<Rec>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(r, t) => ".Length..], run);
    private static RecEnd W(Func<IQueryable<Rec>, IQueryable<Rec>, object?> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(r, t) => ".Length..], run);

    /// <summary>Records made of rows, of groups, of rows within groups, of joins and of subqueries.</summary>
    private static readonly Made[] Makes =
    [
        M((q, o, y) => q.Select(x => new Rec(x.Id, x.N, x.T, x.D, null))), M((q, o, y) => q.Select(x => new Rec(x.Id, x.K > 2 ? x.N : x.K, x.T ?? x.S, x.D, x.B ? new Pair(x.K, x.T) : null))), M((q, o, y) => q.Select((x, i) => new Rec(i, x.K, x.S, x.F ?? x.D, new Pair(i, x.S)))),
        M((q, o, y) => q.GroupBy(x => x.K).Select(g => new Rec(g.Key, g.Max(x => x.N), g.Min(x => x.T), g.Sum(x => x.K), null))), M((q, o, y) => q.GroupBy(x => x.N).Select(g => new Rec(g.Count(), g.Key, g.First().S, g.Max(x => x.D), g.Key == null ? null : new Pair(g.Key.Value, g.Max(x => x.S))))), M((q, o, y) => q.GroupBy(x => new { x.T, x.B }).Select(g => new Rec(g.Min(x => x.Id), g.Count(), g.Key.T, g.Average(x => x.K), g.Key.B ? new Pair(g.Count(), g.Key.T) : null))),
        M((q, o, y) => q.GroupBy(x => x.E, (e, g) => new Rec(g.Count(), (int)e, e.ToString(), 1, null))), M((q, o, y) => q.GroupBy(x => x.D).Where(g => g.Count() > 1).OrderBy(g => g.Min(x => x.Id)).Select(g => new Rec(g.Min(x => x.Id), g.Count(), null, g.Key, null))), M((q, o, y) => from g in q.GroupBy(x => x.K) from x in g select new Rec(x.Id, g.Count(), x.S, g.Max(z => z.K), new Pair(g.Key, g.Min(z => z.S)))),
        M((q, o, y) => from g in q.GroupBy(x => x.T) from x in g where x.Id != g.Min(z => z.Id) select new Rec(x.Id, g.Count(z => z.Id < x.Id), g.Key, x.D, null)), M((q, o, y) => from g in q.GroupBy(x => x.B) from a in g from b in g where a.Id < b.Id && a.K == b.K select new Rec(a.Id, b.Id, b.T, a.D, new Pair(g.Count(), a.S))), M((q, o, y) => q.GroupBy(x => x.K).SelectMany(g => g.OrderByDescending(x => x.Id).Take(2), (g, x) => new Rec(x.Id, g.Key, x.T, x.D, null))),
        M((q, o, y) => from x in q join k in y on x.K equals k.Id into ks from k in ks.DefaultIfEmpty() select new Rec(x.Id, k == null ? null : k.W, k == null ? "-" : k.Name, x.D, k == null ? null : new Pair(k.Id, k.Name))), M((q, o, y) => q.Join(o, x => x.K, z => z.K, (x, z) => new Rec(x.Id, z.Id, x.T, z.D, new Pair(z.K, z.T)))), M((q, o, y) => from x in q join k in y on x.N equals k.W into ks select new Rec(x.Id, ks.Count(), ks.Max(k => k.Name), x.D, null)),
        M((q, o, y) => q.Select(x => new Rec(x.Id, o.Where(z => z.K == x.K).Max(z => (int?)z.Id), o.Where(z => z.N == x.N).OrderBy(z => z.Id).Select(z => z.S).FirstOrDefault(), o.Count(z => z.K < x.K), null))), M((q, o, y) => from x in q let c = o.Count(z => z.N == x.N) where c < 3 select new Rec(x.Id, c, x.S, x.D, new Pair(c, x.T))), M((q, o, y) => from x in q from z in o.Where(z => z.K >= x.K).OrderBy(z => z.K).ThenBy(z => z.Id).Take(2).DefaultIfEmpty() select new Rec(x.Id, z == null ? null : z.Id, z == null ? null : z.T, x.D, null)),
        M((q, o, y) => q.Select(x => new Rec(x.Id, 1, x.T, x.D, null)).Concat(o.Select(z => new Rec(z.Id, z.N, null, 2, new Pair(z.K, z.S))))), M((q, o, y) => q.Zip(o, (x, z) => new Rec(x.Id, z.Id, z.T, x.D, x.K > z.K ? new Pair(x.K, z.S) : null))), M((q, o, y) => q.CountBy(x => x.S).Select(p => new Rec(p.Value, p.Value, p.Key, 0, null))), M((q, o, y) => q.GroupBy(x => x.K).Select(g => g.OrderBy(x => x.D).ThenBy(x => x.Id).First()).Select(x => new Rec(x.Id, x.N, x.T, x.D, null))),
    ];

    private static readonly RecStep[] RecSteps =
    [
        V((r, t) => r.Where(x => x.P == null)), V((r, t) => r.Where(x => x.P != null && x.P.A > 1)), V((r, t) => r.Where(x => x.A > 1 || x.B == null)), V((r, t) => r.Where(x => x.C.Equals(x.C) && x.C < 3)), V((r, t) => r.Where((x, i) => i % 2 == 0)), V((r, t) => r.Where(x => (x.B ?? "").Length > 0)),
        V((r, t) => r.OrderBy(x => x.B).ThenBy(x => x.Id)), V((r, t) => r.OrderByDescending(x => x.C).ThenBy(x => x.A)), V((r, t) => r.OrderBy(x => x.P == null).ThenBy(x => x.B)), V((r, t) => r.OrderBy(x => x.P == null ? -1 : x.P.A)), V((r, t) => r.Skip(1)), V((r, t) => r.Take(6)), V((r, t) => r.TakeLast(5)), V((r, t) => r.Reverse()),
        V((r, t) => r.Distinct()), V((r, t) => r.DistinctBy(x => x.A)), V((r, t) => r.DistinctBy(x => x.P)), V((r, t) => r.DistinctBy(x => new { x.B, N = x.P == null })), V((r, t) => r.Concat(t)), V((r, t) => r.Union(t)), V((r, t) => r.Except(t)), V((r, t) => r.Intersect(t)), V((r, t) => r.ExceptBy(t.Select(z => z.B), x => x.B)), V((r, t) => r.UnionBy(t, x => x.P)),
        V((r, t) => r.Where(x => t.Any(z => z.A == x.A))), V((r, t) => r.Where(x => !t.Any(z => z.B == x.B && z.Id > x.Id))), V((r, t) => r.Select(x => new Rec(x.Id, x.P == null ? null : x.P.A, x.B, x.C * 2, x.P))), V((r, t) => r.Select(x => new Rec(x.Id, x.A, x.P == null ? "none" : x.P.B, x.C, x.A == null ? null : new Pair(x.A.Value, x.B)))), V((r, t) => r.Select((x, i) => new Rec(i, x.A, x.B, x.C, x.P ?? new Pair(i, "new")))),
        V((r, t) => r.GroupBy(x => x.P).Select(g => new Rec(g.Count(), g.Max(x => x.A), g.Min(x => x.B), g.Max(x => x.C), g.Key))), V((r, t) => r.GroupBy(x => x.B).Select(g => g.First())), V((r, t) => from g in r.GroupBy(x => x.A) from x in g where x.Id == g.Max(z => z.Id) select x), V((r, t) => r.GroupBy(x => x.C).SelectMany(g => g.OrderBy(x => x.Id).Take(1))), V((r, t) => from x in r join z in t on x.A equals z.A select new Rec(x.Id, z.Id, x.B, z.C, z.P)), V((r, t) => from x in r from z in t.Where(z => z.Id > x.Id).OrderBy(z => z.Id).ThenBy(z => z.B).Take(1) select new Rec(x.Id, z.Id, z.B, x.C, x.P)),
        V((r, t) => r.Select(x => new { x, w = x.A ?? 0 }).Where(p => p.w >= 0).OrderBy(p => p.w).Select(p => p.x)), V((r, t) => r.SkipWhile(x => x.P == null)), V((r, t) => r.TakeWhile(x => x.A != 0)), V((r, t) => r.Append(new Rec(-1, null, "end", 0.5, new Pair(1, null)))), V((r, t) => r.DefaultIfEmpty(new Rec(-2, 1, null, 1, null))), V((r, t) => r.Index().OrderByDescending(p => p.Index).Select(p => p.Item)),
    ];

    private static readonly RecEnd[] RecEnds =
    [
        W((r, t) => r), W((r, t) => r.Count()), W((r, t) => r.Select(x => x.P)), W((r, t) => r.Select(x => new { x.Id, N = x.P == null ? null : x.P.B })), W((r, t) => r.FirstOrDefault(x => x.P != null)), W((r, t) => r.Any(x => x.P == null && x.A != null)), W((r, t) => r.Sum(x => x.A)), W((r, t) => r.Max(x => x.B)), W((r, t) => r.MinBy(x => x.C)), W((r, t) => r.GroupBy(x => x.P)), W((r, t) => r.GroupBy(x => x.A).Select(g => new { g.Key, N = g.Count(x => x.P != null), L = g.Select(x => x.B).ToList() })),
        W((r, t) => r.GroupBy(x => new { x.P, x.B }).Select(g => new { g.Key, N = g.Count() })), W((r, t) => r.Contains(new Rec(1, 1, "a", 1, null))), W((r, t) => r.Select(x => x.C).Distinct().Order()), W((r, t) => r.Zip(t)), W((r, t) => r.Chunk(2)), W((r, t) => r.SequenceEqual(t)), W((r, t) => r.CountBy(x => x.B ?? "-")), W((r, t) => from g in r.GroupBy(x => x.B) from a in g from b in g where a.Id < b.Id select new { A = a.Id, B = b.Id, g.Key }), W((r, t) => r.LastOrDefault()), W((r, t) => r.Select(x => new { x, M = t.Where(z => z.A == x.A).Sum(z => z.C) })), W((r, t) => r.Average(x => x.A)), W((r, t) => r.ElementAtOrDefault(2)), W((r, t) => r.ToLookup(x => x.B)),
    ];

    /// <summary>Records, steps over them, with records of the same kind made of the other rows beside them, and an end.</summary>
    private static End OverRecords(Made made, IReadOnlyList<RecStep> steps, RecEnd end) =>
        new($"{made.Name}{string.Concat(steps.Select(s => $"\n     -> {s.Name}"))}\n     => {end.Name}", (q, o, y) =>
        {
            var t = made.Run(o, q, y);
            return end.Run(steps.Aggregate(made.Run(q, o, y), (r, step) => step.Run(r, t)), t);
        }) { Fewer = () => steps.Select((_, i) => OverRecords(made, [.. steps.Where((_, j) => j != i)], end)) };

    /// <summary>Chains over a sequence of single values: those of a member, or what steps make of them.</summary>
    private static Func<Random, End> Values<V>(System.Linq.Expressions.Expression<Func<Sale, V>> member, System.Linq.Expressions.Expression<Func<V, bool>> condition, System.Linq.Expressions.Expression<Func<V, int>> number, V extra, [CallerArgumentExpression(nameof(member))] string name = "")
    {
        (string Name, Func<IQueryable<V>, IQueryable<V>, IQueryable<V>> Run)[] steps =
        [
            ("Where", (v, w) => v.Where(condition)), ("Order", (v, w) => v.Order()), ("OrderDescending", (v, w) => v.OrderDescending()), ("OrderBy number", (v, w) => v.OrderBy(number)), ("Distinct", (v, w) => v.Distinct()), ("Reverse", (v, w) => v.Reverse()), ("Skip 1", (v, w) => v.Skip(1)), ("Take 5", (v, w) => v.Take(5)), ("TakeLast 4", (v, w) => v.TakeLast(4)), ("Take ^3..^1", (v, w) => v.Take(^3..^1)),
            ("Concat", (v, w) => v.Concat(w)), ("Union", (v, w) => v.Union(w)), ("Intersect", (v, w) => v.Intersect(w)), ("Except", (v, w) => v.Except(w)), ("Append", (v, w) => v.Append(extra)), ("Prepend", (v, w) => v.Prepend(extra)), ("DefaultIfEmpty", (v, w) => v.DefaultIfEmpty(extra)), ("TakeWhile", (v, w) => v.TakeWhile(condition)), ("SkipWhile", (v, w) => v.SkipWhile(condition)),
            ("Where (x, i)", (v, w) => v.Where((x, i) => i % 2 == 0)), ("DistinctBy number", (v, w) => v.DistinctBy(number)), ("GroupBy first", (v, w) => v.GroupBy(x => x).Select(g => g.Key)), ("GroupBy rows", (v, w) => v.GroupBy(number).SelectMany(g => g)), ("Zip", (v, w) => v.Zip(w, (a, b) => b)), ("Index", (v, w) => v.Index().Where(p => p.Index > 0).Select(p => p.Item)), ("Any in other", (v, w) => v.Where(x => w.Contains(x))), ("not in other", (v, w) => v.Where(x => !w.Contains(x))), ("let", (v, w) => v.Select(x => new { x, n = 1 }).Select(p => p.x)),
        ];
        (string Name, Func<IQueryable<V>, IQueryable<V>, object?> Run)[] ends =
        [
            ("all", (v, w) => v), ("Count", (v, w) => v.Count()), ("Count where", (v, w) => v.Count(condition)), ("FirstOrDefault", (v, w) => v.FirstOrDefault()), ("Last", (v, w) => v.Last()), ("Min", (v, w) => v.Min()), ("Max", (v, w) => v.Max()), ("Sum number", (v, w) => v.Sum(number)), ("Contains", (v, w) => v.Contains(extra)), ("SequenceEqual", (v, w) => v.SequenceEqual(w)), ("ElementAtOrDefault", (v, w) => v.ElementAtOrDefault(1)), ("MaxBy number", (v, w) => v.MaxBy(number)),
            ("pairs", (v, w) => v.Select((x, i) => new { i, x })), ("groups", (v, w) => v.GroupBy(x => x).Select(g => new { g.Key, N = g.Count() })), ("groups of number", (v, w) => v.GroupBy(number).Select(g => new { g.Key, M = g.Max(), L = g.ToList() })), ("whole groups", (v, w) => v.GroupBy(number)), ("Chunk", (v, w) => v.Chunk(2)), ("Zip", (v, w) => v.Zip(w)), ("ToHashSet", (v, w) => v.ToHashSet().Count), ("rows of groups", (v, w) => from g in v.GroupBy(number) from x in g select new { g.Key, x, N = g.Count() }), ("Join", (v, w) => v.Join(w, x => x, z => z, (x, z) => new { x, z })), ("SelectMany", (v, w) => from x in v from z in w.Take(2) select new { x, z }), ("count in other", (v, w) => v.Select(x => new { x, N = w.Count(z => z!.Equals(x)) })),
        ];
        return r => Chain([.. Enumerable.Range(0, r.Next(0, 5)).Select(_ => steps[r.Next(steps.Length)])], ends[r.Next(ends.Length)]);

        End Chain((string Name, Func<IQueryable<V>, IQueryable<V>, IQueryable<V>> Run)[] chosen, (string Name, Func<IQueryable<V>, IQueryable<V>, object?> Run) end) =>
            new($"q.Select({name}) -> {string.Join(" -> ", chosen.Select(c => c.Name))} => {end.Name}  [where {condition}, number {number}]", (q, o, _) =>
            {
                var w = o.Select(member);
                return end.Run(chosen.Aggregate(q.Select(member), (v, step) => step.Run(v, w)), w);
            }) { Fewer = () => chosen.Select((_, i) => Chain([.. chosen.Where((_, j) => j != i)], end)) };
    }

    private static readonly Func<Random, End>[] Singles =
    [
        Values(x => x.N, x => x > 1, x => x ?? 5, 2), Values(x => x.K, x => x > 1, x => x % 3, 2), Values(x => x.D, x => x < 2, x => x.Equals(0.5) ? 1 : 2, 1.0), Values(x => x.F, x => x != null, x => x == null ? 0 : 1, null), Values(x => x.S, x => x != "a", x => x.Length, "b"), Values(x => x.T, x => x == null || x.CompareTo("a") > 0, x => (x ?? "").Length, null),
        Values(x => x.E, x => x != Level.Mid, x => (int)x, Level.High), Values(x => x.Day, x => x.Month == 1, x => x.Day, new DateOnly(2024, 2, 1)), Values(x => x.B, x => x, x => x ? 1 : 0, true), Values(x => x.Day.ToDateTime(new TimeOnly(x.K, 30)), x => x.Hour > 1, x => x.Hour, new DateTime(2024, 1, 1)), Values(x => x.K * 1.5m, x => x > 1.5m, x => (int)x, 3m), Values(x => (long)x.K, x => x > 1, x => (int)x, 4L),
        // Computed values.
        Values(x => x.S + x.K, x => x.Length > 1, x => x.IndexOf('a'), "b2"), Values(x => x.S.ToUpper(), x => x.StartsWith("A"), x => x.Length, "B"), Values(x => x.S.PadLeft(3, '.').Substring(1), x => x.EndsWith("b"), x => x.LastIndexOf('b'), ".a"), Values(x => x.T == null ? "none" : x.T.Replace("a", "xx"), x => x.Contains('x'), x => x.Length, "none"), Values(x => $"{x.S}-{x.N}", x => x != "-", x => x.Length, "a-1"), Values(x => string.Concat(x.S, ",", x.E.ToString()), x => x.Contains("Low"), x => x.Length, ",Low"),
        Values(x => x.S.Length == 0 ? '_' : x.S[0], x => x != 'a', x => x == '_' ? 0 : 1, 'b'), Values(x => string.IsNullOrEmpty(x.T), x => !x, x => x ? 2 : 3, false), Values(x => Math.Sign(x.S.CompareTo("ab")), x => x >= 0, x => x, 0), Values(x => x.T!.Length, x => x > 0, x => x, 1),
        Values(x => x.Day.AddMonths(x.K), x => x.Day > 28, x => x.Month, new DateOnly(2024, 2, 29)), Values(x => x.Day.DayOfWeek, x => x != DayOfWeek.Monday, x => (int)x, DayOfWeek.Friday), Values(x => x.Day.DayOfYear + x.Day.Year, x => x % 2 == 0, x => x % 7, 2053), Values(x => TimeSpan.FromMinutes(x.K * 45), x => x.TotalHours > 1, x => x.Minutes, TimeSpan.FromHours(1)), Values(x => new TimeOnly(x.K, 5).AddMinutes(x.K * 400), x => x.Hour < 12, x => x.Minute, new TimeOnly(1, 2)), Values(x => new DateTime(2024, 2, 28).AddHours(x.K * 13 - 20), x => x.Day == 28, x => x.Hour, new DateTime(2024, 2, 28)),
        Values(x => x.N + x.K, x => x > 2, x => x ?? -1, 3), Values(x => x.N ?? x.K, x => x != 0, x => x % 2, 3), Values(x => x.N == null ? (Level?)null : x.E, x => x != Level.Low, x => x == null ? -1 : (int)x, Level.Mid), Values(x => x.N > 1, x => x, x => x ? 1 : 0, true), Values(x => (bool?)(x.N == null ? null : x.N > 1), x => x != false, x => x == null ? 2 : 1, true),
        Values(x => Math.Round(x.D, MidpointRounding.AwayFromZero), x => x > 0, x => x > 1 ? 1 : 0, 1.0), Values(x => Math.Max(x.D, x.K), x => x < 3, x => x < 2 ? 1 : 0, 2.0), Values(x => (x.F ?? 0) / x.K, x => x > 0.3, x => double.IsNaN(x) ? 1 : 0, 1.0), Values(x => Math.Sign(x.K - 2) * Math.Abs(x.K - 3), x => x <= 0, x => x, -1), Values(x => (7 - x.K * 3) / 2, x => x < 1, x => x % 3, -1), Values(x => (7 - x.K * 3) % 4, x => x < 1, x => x, -1), Values(x => x.K << 2 ^ x.Id, x => (x & 4) != 0, x => x >> 1, 4), Values(x => (byte)(x.K * 100), x => x > 100, x => x / 50, (byte)200), Values(x => (float)x.K / 3, x => x > 0.5f, x => (int)x, 1f), Values(x => x.K > 2 ? 2.5m : 3m, x => x > 2.7m, x => (int)(x * 2), 1.25m),
    ];

    private static Data Make(Random r)
    {
        T Pick<T>(T[] values) => values[r.Next(values.Length)];
        Sale Row(int id) => new(id, r.Next(0, 5), Pick<int?>([null, null, 0, 1, 2, 3, 7]), Pick([-2.5, 0.0, 0.5, 1.0, 2.5, double.NaN]), Pick<double?>([null, 0.5, 1.0, 2.5, double.NaN]), Pick(["", "a", "ab", "b", "B"]), Pick<string?>([null, "", "a", "b", "é"]), Pick([Level.Low, Level.High, Level.Mid]), r.Next(2) == 0, new DateOnly(2024, 1, 29).AddDays(r.Next(5)));
        Sale[] rows = [.. Enumerable.Range(0, Pick([0, 1, 5, 9, 12])).Select(Row)];
        // Some rows are in both.
        Sale[] others = [.. rows.Where(_ => r.Next(3) == 0), .. Enumerable.Range(20, r.Next(0, 6)).Select(Row)];
        return new(rows, others, [.. Enumerable.Range(0, r.Next(0, 5)).Select(i => new Shop(i, Pick(["one", "two", "three"]), Pick<int?>([null, 1, 2, 3])))]);
    }

    private static readonly bool StrictDecimals = Environment.GetEnvironmentVariable("FUZZ_DECIMAL_PLACES") == "14";

    internal static string Text(object? value) => value switch
    {
        null => "null",
        string s => $"\"{s}\"",
        double d => d == 0 ? "0" : d.ToString("G12"),
        _ when value.GetType() is { IsGenericType: true } t && value is IEnumerable e && t.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IGrouping<,>)) is { } grouping => $"{Text(grouping.GetProperty("Key")!.GetValue(value))}:{List(e)}",
        // A column has one scale for all its values.
        // To 14 places and 17 significant digits: a quotient keeps 18 places, which a product with a large value (a
        // DECIMAL(15, 2) column) moves up. FUZZ_DECIMAL_PLACES=14: 14 places only (then every difference of a large value
        // should come of a quotient or a double).
        decimal d => decimal.Round(d, StrictDecimals ? 14 : Math.Clamp(17 - decimal.Truncate(Math.Abs(d)).ToString(System.Globalization.CultureInfo.InvariantCulture).Length, 0, 14))
            .ToString("G29", System.Globalization.CultureInfo.InvariantCulture),
        // A date-time column holds microseconds.
        DateTime t => t.ToString("yyyy-MM-ddTHH:mm:ss.ffffff"),
        float f => f == 0 ? "0" : f.ToString(System.Globalization.CultureInfo.InvariantCulture),
        DateOnly t => t.ToString("O"),
        TimeOnly t => t.ToString("O"),
        // A duration column holds microseconds (as linq.md says): the ticks below them are cut, toward zero, as it stores them.
        TimeSpan t => TimeSpan.FromTicks(t.Ticks / 10 * 10).ToString("c"),
        IEnumerable e => List(e),
        ITuple t => $"({string.Join(", ", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        Sale s => $"#{s.Id}({s.K} {Text(s.N)} {Text(s.D)} {Text(s.F)} {Text(s.S)} {Text(s.T)} {s.E} {(s.B ? "t" : "f")} {s.Day:dd})",
        _ when value.GetType() is var t && !t.IsPrimitive && !t.IsEnum && t.Namespace != "System" => $"{{{string.Join(", ", t.GetProperties().Select(p => $"{p.Name}={Text(p.GetValue(value))}"))}}}",
        _ => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)!,
    };

    internal static string List(IEnumerable values) => $"[{string.Join("; ", values.Cast<object?>().Select(Text))}]";

    internal static Exception Cause(Exception e) => e is AggregateException or System.Reflection.TargetInvocationException && e.InnerException is { } inner ? Cause(inner) : e;

    private enum Kind { Same, Refused, Throws, Order, Differs, RefThrows }

    private static (Kind Kind, string Want, string Got) Run(Data data, IReadOnlyList<Step> steps, End end)
    {
        object? Over(IQueryable<Sale> q, IQueryable<Sale> o, IQueryable<Shop> y) => end.Run(steps.Aggregate(q, (rows, step) => step.Run(rows, o, y)), o, y);
        string want;
        try { want = Text(Over(data.Rows.AsQueryable(), data.Others.AsQueryable(), data.Shops.AsQueryable())); }
        catch (Exception e) { return (Kind.RefThrows, Cause(e).GetType().Name, ""); }
        using DataFrame rows = DataFrame.From<Sale>(data.Rows), others = DataFrame.From<Sale>(data.Others), shops = DataFrame.From<Shop>(data.Shops);
        try
        {
            string got = Text(Over(rows.AsQueryable<Sale>(), others.AsQueryable<Sale>(), shops.AsQueryable<Shop>()));
            return (got == want ? Kind.Same : Sorted(got) == Sorted(want) ? Kind.Order : Kind.Differs, want, got);
        }
        catch (Exception e)
        {
            var cause = Cause(e);
            string message = cause.Message.ReplaceLineEndings(" ");
            return (cause is PolarsPushdownException ? Kind.Refused : Kind.Throws, want, $"{cause.GetType().Name}: {message}");
        }
        finally { NeverNulls.Check(); }

        static string Sorted(string text) => string.Concat(text.Order());
    }

    /// <summary>The smallest of the steps and rows with the same kind of outcome.</summary>
    private static (Data Data, List<Step> Steps, End End) Shrink(Data data, List<Step> steps, End end, Kind kind)
    {
        bool Holds(Data d, List<Step> s) => Run(d, s, end).Kind == kind;
        for (int i = steps.Count - 1; i >= 0; i--)
            if (List_(steps, i) is var fewer && Holds(data, fewer)) steps = fewer;
        while (end.Fewer().FirstOrDefault(fewer => Run(data, steps, fewer).Kind == kind) is { } shorter) end = shorter;
        for (int pass = 0; pass < 2; pass++)
        {
            for (int i = data.Rows.Length - 1; i >= 0; i--)
                if (data with { Rows = [.. data.Rows[..i], .. data.Rows[(i + 1)..]] } is var fewer && Holds(fewer, steps)) data = fewer;
            for (int i = data.Others.Length - 1; i >= 0; i--)
                if (data with { Others = [.. data.Others[..i], .. data.Others[(i + 1)..]] } is var fewer && Holds(fewer, steps)) data = fewer;
            for (int i = data.Shops.Length - 1; i >= 0; i--)
                if (data with { Shops = [.. data.Shops[..i], .. data.Shops[(i + 1)..]] } is var fewer && Holds(fewer, steps)) data = fewer;
        }
        return (data, steps, end);

        static List<Step> List_(List<Step> steps, int without) => [.. steps.Where((_, i) => i != without)];
    }

    public static void Run(long seed, int count, bool showRefused, bool each = false)
    {
        Dictionary<Kind, int> kinds = [];
        // A finding is known by its smallest steps and end.
        Dictionary<string, (int Count, string Report)> findings = [];
        Dictionary<string, (int Count, string Report)> refusals = [];
        // Every shape alone, again and again over other data: from the second time on, its plan comes from the cache.
        (List<Step>, End)[] alone = each
            ? [.. RowSteps.Select(step => (new List<Step> { step }, Ends[0])), .. Ends.Select(end => (new List<Step>(), end)),
                .. Makes.SelectMany(made => RecEnds.Take(3).Select(end => (new List<Step>(), OverRecords(made, [], end)))),
                .. RecSteps.Select(step => (new List<Step>(), OverRecords(Makes[1], [step], RecEnds[0]))), .. RecEnds.Select(end => (new List<Step>(), OverRecords(Makes[1], [], end)))]
            : [];
        for (int i = 0; i < (each ? count * alone.Length : count); i++)
        {
            Random r = new(unchecked((int)(seed * 1_000_003 + i)));
            var data = Make(r);
            var (steps, end) = each ? alone[i % alone.Length] : Chosen(r);
            var (kind, _, _) = Run(data, steps, end);
            kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
            if (kind is Kind.Same or Kind.RefThrows || kind == Kind.Refused && !showRefused) continue;
            (data, steps, end) = Shrink(data, steps, end, kind);
            var (_, want, got) = Run(data, steps, end);
            string shape = $"{string.Join("\n     ", steps.Select(s => s.Name))}\n  => {end.Name}";
            var into = kind == Kind.Refused ? refusals : findings;
            string key = kind + shape;
            into[key] = into.TryGetValue(key, out var known)
                ? known with { Count = known.Count + 1 }
                : (1, $"{kind} (seed {seed}, case {i})\n     {shape}\n  q {List(data.Rows)}\n  o {List(data.Others)}\n  y {List(data.Shops)}\n  want {Cut(want)}\n  got  {Cut(got)}");
        }
        Console.WriteLine($"STEPS seed={seed} count={count} {string.Join(" ", kinds.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"))}; {findings.Count} findings, {refusals.Count} refused shapes");
        foreach (var (n, report) in findings.Values.Concat(refusals.Values).OrderByDescending(f => f.Count)) Console.WriteLine($"\n--- x{n} {report}");

        static (List<Step>, End) Chosen(Random r)
        {
            List<Step> steps = [.. Enumerable.Range(0, r.Next(0, 5)).Select(_ => RowSteps[r.Next(RowSteps.Length)])];
            return (steps, r.Next(3) == 0 ? Singles[r.Next(Singles.Length)](r)
                : r.Next(2) == 0 ? Ends[r.Next(Ends.Length)]
                : OverRecords(Makes[r.Next(Makes.Length)], [.. Enumerable.Range(0, r.Next(0, 4)).Select(_ => RecSteps[r.Next(RecSteps.Length)])], RecEnds[r.Next(RecEnds.Length)]));
        }

        static string Cut(string text) => text.Length > 600 ? text[..600] + ".." : text;
    }
}
