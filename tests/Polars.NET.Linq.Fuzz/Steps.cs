using System.Collections;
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

/// <summary>
/// Chains of steps that are no relational algebra: positions, slices, steps over groups and their elements, pairs within a group,
/// keys that may be missing, objects a condition chooses, By operators, Zip, Chunk. Compared with LINQ to Objects element by element,
/// in order. A failure is made smaller by leaving out steps and rows. Usage: <c>steps &lt;seed&gt; &lt;count&gt; [show-refused]</c>.
/// </summary>
public static class Steps
{
    private sealed record Step(string Name, Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, IQueryable<Sale>> Run);
    private sealed record End(string Name, Func<IQueryable<Sale>, IQueryable<Sale>, IQueryable<Shop>, object?> Run);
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
        .. Groups(x => new { x.B, x.N }), .. Groups(x => new { x.T, Big = x.D > 1 }), .. Groups(x => new Pair(x.K, x.T)), .. Groups(x => new Loose(x.N, x.T)), .. Groups(x => new { P = new Loose(x.N, null), x.K }), .. Groups(x => ValueTuple.Create(x.K, x.B)), .. Sides()];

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
        T((q, o, y) => q.Select(x => new { x.Id, First = o.Where(z => z.K == x.K).OrderBy(z => z.D).ThenBy(z => z.Id).FirstOrDefault() })), T((q, o, y) => q.Select(x => new { x.Id, L = o.Where(z => z.K == x.K).Select(z => z.Id).ToList() })), T((q, o, y) => from x in q from k in y.Where(k => k.Id > x.K).DefaultIfEmpty() select new { x.Id, N = k == null ? "-" : k.Name }), T((q, o, y) => from x in q from z in o where z.K == x.K && z.Id != x.Id select new { x.Id, Z = z.Id }),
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
        ];
    }

    private static Data Make(Random r)
    {
        T Pick<T>(T[] values) => values[r.Next(values.Length)];
        Sale Row(int id) => new(id, r.Next(0, 5), Pick<int?>([null, null, 0, 1, 2, 3, 7]), Pick([-2.5, 0.0, 0.5, 1.0, 2.5, double.NaN]), Pick<double?>([null, 0.5, 1.0, 2.5, double.NaN]), Pick(["", "a", "ab", "b", "B"]), Pick<string?>([null, "", "a", "b", "é"]), Pick([Level.Low, Level.High, Level.Mid]), r.Next(2) == 0, new DateOnly(2024, 1, 29).AddDays(r.Next(5)));
        Sale[] rows = [.. Enumerable.Range(0, Pick([0, 1, 5, 9, 12])).Select(Row)];
        // Some rows are in both.
        Sale[] others = [.. rows.Where(_ => r.Next(3) == 0), .. Enumerable.Range(20, r.Next(0, 6)).Select(Row)];
        return new(rows, others, [.. Enumerable.Range(0, r.Next(0, 5)).Select(i => new Shop(i, Pick(["one", "two", "three"]), Pick<int?>([null, 1, 2, 3])))]);
    }

    private static string Text(object? value) => value switch
    {
        null => "null",
        string s => $"\"{s}\"",
        double d => d == 0 ? "0" : d.ToString("G12"),
        _ when value.GetType() is { IsGenericType: true } t && value is IEnumerable e && t.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IGrouping<,>)) is { } grouping => $"{Text(grouping.GetProperty("Key")!.GetValue(value))}:{List(e)}",
        IEnumerable e => List(e),
        ITuple t => $"({string.Join(", ", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        Sale s => $"#{s.Id}({s.K} {Text(s.N)} {Text(s.D)} {Text(s.F)} {Text(s.S)} {Text(s.T)} {s.E} {(s.B ? "t" : "f")} {s.Day:dd})",
        _ when value.GetType() is var t && !t.IsPrimitive && !t.IsEnum && t.Namespace != "System" => $"{{{string.Join(", ", t.GetProperties().Select(p => $"{p.Name}={Text(p.GetValue(value))}"))}}}",
        _ => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)!,
    };

    private static string List(IEnumerable values) => $"[{string.Join("; ", values.Cast<object?>().Select(Text))}]";

    private static Exception Cause(Exception e) => e is AggregateException or System.Reflection.TargetInvocationException && e.InnerException is { } inner ? Cause(inner) : e;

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

        static string Sorted(string text) => string.Concat(text.Order());
    }

    /// <summary>The smallest of the steps and rows with the same kind of outcome.</summary>
    private static (Data Data, List<Step> Steps) Shrink(Data data, List<Step> steps, End end, Kind kind)
    {
        bool Holds(Data d, List<Step> s) => Run(d, s, end).Kind == kind;
        for (int i = steps.Count - 1; i >= 0; i--)
            if (List_(steps, i) is var fewer && Holds(data, fewer)) steps = fewer;
        for (int pass = 0; pass < 2; pass++)
        {
            for (int i = data.Rows.Length - 1; i >= 0; i--)
                if (data with { Rows = [.. data.Rows[..i], .. data.Rows[(i + 1)..]] } is var fewer && Holds(fewer, steps)) data = fewer;
            for (int i = data.Others.Length - 1; i >= 0; i--)
                if (data with { Others = [.. data.Others[..i], .. data.Others[(i + 1)..]] } is var fewer && Holds(fewer, steps)) data = fewer;
            for (int i = data.Shops.Length - 1; i >= 0; i--)
                if (data with { Shops = [.. data.Shops[..i], .. data.Shops[(i + 1)..]] } is var fewer && Holds(fewer, steps)) data = fewer;
        }
        return (data, steps);

        static List<Step> List_(List<Step> steps, int without) => [.. steps.Where((_, i) => i != without)];
    }

    public static void Run(long seed, int count, bool showRefused)
    {
        Dictionary<Kind, int> kinds = [];
        // A finding is known by its smallest steps and end.
        Dictionary<string, (int Count, string Report)> findings = [];
        Dictionary<string, (int Count, string Report)> refusals = [];
        for (int i = 0; i < count; i++)
        {
            Random r = new(unchecked((int)(seed * 1_000_003 + i)));
            var data = Make(r);
            List<Step> steps = [.. Enumerable.Range(0, r.Next(0, 5)).Select(_ => RowSteps[r.Next(RowSteps.Length)])];
            var end = Ends[r.Next(Ends.Length)];
            var (kind, _, _) = Run(data, steps, end);
            kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
            if (kind is Kind.Same or Kind.RefThrows || kind == Kind.Refused && !showRefused) continue;
            (data, steps) = Shrink(data, steps, end, kind);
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

        static string Cut(string text) => text.Length > 600 ? text[..600] + ".." : text;
    }
}
