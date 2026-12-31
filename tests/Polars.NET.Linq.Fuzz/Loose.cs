#nullable disable warnings
using System.Runtime.CompilerServices;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.NET.Linq.Fuzz;

/// <summary>A row whose members may all be null: present with all of them null is not missing.</summary>
public record Lax(string? Aa, int? K, double? V);

/// <summary>A sale and a loose row, either of which a join may leave out.</summary>
public record LPair(Sale X, Lax? Y);

/// <summary>
/// Missing entities against present ones whose members are all null: an entity of no non-nullable member, joined so that a
/// side may be missing in every way (left, right and full joins and GroupJoin with DefaultIfEmpty on a member, a computed and
/// a constant key; a lateral; a zip or cross join with a sequence of missing ones), read in every way (null tests, the entity
/// whole, ??, a key of a grouping, Distinct). Rows are compared as multisets: the order is not what this mode tests. Usage:
/// <c>loose &lt;seed&gt; &lt;times&gt; [show-refused]</c> runs every way with every reading over that many data sets.
/// </summary>
public static class LooseRows
{
    private sealed record Way(string Name, Func<IQueryable<Sale>, IQueryable<Lax>, IQueryable<LPair>> Run);
    private sealed record Read(string Name, Func<IQueryable<LPair>, IQueryable<Lax>, object?> Run);

    private static Way W(Func<IQueryable<Sale>, IQueryable<Lax>, IQueryable<LPair>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(q, p) => ".Length..], run);
    private static Read R(Func<IQueryable<LPair>, object?> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["j => ".Length..], (j, _) => run(j));
    private static Read RP(Func<IQueryable<LPair>, IQueryable<Lax>, object?> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(j, p) => ".Length..], run);

    private static readonly Sale Given = new(7, 1, null, 1.0, null, "a", null, Level.Low, true, new(2024, 1, 1));

    /// <summary>
    /// ToLookup over a query (Polars' extension) or over LINQ to Objects' side (whose EnumerableQuery Polars' extension would
    /// catch too: the reference is Enumerable.ToLookup).
    /// </summary>
    private static ILookup<TKey, TElement> Lookup<TSource, TKey, TElement>(IQueryable<TSource> j, System.Linq.Expressions.Expression<Func<TSource, TKey>> key, System.Linq.Expressions.Expression<Func<TSource, TElement>> element)
        => j is EnumerableQuery ? j.AsEnumerable().ToLookup(key.Compile(), element.Compile()) : j.ToLookup(key, element);

    /// <summary>A lookup's groups in key order, each with its elements as a multiset.</summary>
    private static string Groups<TKey, TElement>(ILookup<TKey, TElement> lookup)
        => string.Join(" | ", lookup.Select(g => $"{Steps.Text(g.Key)}:[{string.Join("; ", g.Select(e => Steps.Text(e)).Order(StringComparer.Ordinal))}]").Order(StringComparer.Ordinal));

    private static readonly Way[] Ways =
    [
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y))),
        W((q, p) => q.Take(2).LeftJoin(p, x => 1, y => 1, (x, y) => new LPair(x, y))),
        W((q, p) => from x in q join y in p on (int?)x.K equals y.K into ys from y in ys.DefaultIfEmpty() select new LPair(x, y)),
        W((q, p) => from x in q join y in p on (int?)x.K equals (y.K ?? 3) into ys from y in ys.DefaultIfEmpty() select new LPair(x, y)),
        W((q, p) => from x in q from y in p.Where(y => y.K == null || y.K == x.K).Take(1).DefaultIfEmpty() select new LPair(x, y)),
        W((q, p) => q.RightJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y))),
        W((q, p) => q.RightJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y))),
        W((q, p) => q.FullJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y))),
        W((q, p) => q.FullJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y))),
        W((q, p) => q.Zip(p, (x, y) => new LPair(x, y))),
        W((q, p) => q.Zip(q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => y), (x, y) => new LPair(x, y))),
        W((q, p) => from x in q.Take(2) from y in q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => y) select new LPair(x, y)),
        // A let of a choice that may be null, in the query that joins (a refusal until 2026-12-16).
        W((q, p) => from x in q join y in p on (int?)x.K equals (y.K ?? 3) into ys from y in ys.DefaultIfEmpty() let m = y == null ? null : new Lax(y.Aa, y.K, 1.0) select new LPair(x, m)),
        W((q, p) => from x in q join y in p on (int?)x.K equals y.K into ys from y in ys.DefaultIfEmpty() let m = y == null || y.K > 2 ? null : new Lax(null, null, null) where x.Id >= 0 select new LPair(x, m)),
        W((q, p) => from x in q let m = p.Where(y => y.K == x.K).Select(y => y.Aa == null ? null : y).FirstOrDefault() select new LPair(x, m)),
        // Rows of a join with rows of their own beside them: given, a default when none is left, and set operations of two joins.
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Append(new LPair(Given, new Lax(null, null, null)))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Append(new LPair(Given, null))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)).Prepend(new LPair(Given, new Lax("z", null, 1.0)))),
        W((q, p) => q.RightJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Prepend(new LPair(null, new Lax(null, null, null)))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Where(t => t.Y != null && t.Y.K == 4).DefaultIfEmpty(new LPair(Given, new Lax(null, null, null)))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)).Where(t => t.Y == null).DefaultIfEmpty(new LPair(Given, null))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Except(q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)).Except(q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Intersect(q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)))),
        W((q, p) => q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)).Intersect(q.LeftJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)))),
        W((q, p) => q.FullJoin(p, x => (int?)x.K, y => y.K ?? 3, (x, y) => new LPair(x, y)).Union(q.LeftJoin(p, x => (int?)x.K, y => y.K, (x, y) => new LPair(x, y)))),
    ];

    private static readonly Read[] Reads =
    [
        R(j => j),
        R(j => j.Select(t => new { Id = t.X == null ? -1 : t.X.Id, Has = t.Y != null })),
        R(j => j.Select(t => t.Y)),
        R(j => j.Where(t => t.Y != null).Select(t => t.X == null ? -1 : t.X.Id)),
        R(j => j.Select(t => t.Y == null ? "none" : t.Y.Aa ?? "-")),
        R(j => j.GroupBy(t => t.Y).Select(g => new { g.Key, N = g.Count() })),
        R(j => j.Count(t => t.Y == null)),
        R(j => j.Select(t => new { t.Y }).Distinct()),
        R(j => j.Select(t => t.Y).Where(y => y != null).Select(y => y.V)),
        R(j => j.Select(t => t.Y ?? new Lax("default", -1, null))),
        R(j => j.Select(t => new { Id = t.X == null ? -1 : t.X.Id, Y = t.Y == null ? null : t.Y })),
        R(j => j.Where(t => t.X == null).Select(t => t.Y)),
        // Set operations and given rows over the entity alone, both operand orders.
        RP((j, p) => j.Select(t => t.Y).Except(p)),
        RP((j, p) => p.Except(j.Select(t => t.Y))),
        RP((j, p) => j.Select(t => t.Y).Intersect(p)),
        RP((j, p) => p.Intersect(j.Select(t => t.Y))),
        RP((j, p) => j.Select(t => t.Y).Except(p.Where(y => y.K == null)).Select(y => y == null)),
        RP((j, p) => p.Where(y => y.Aa == null).Intersect(j.Select(t => t.Y)).Count()),
        R(j => j.Select(t => t.Y).Append(new Lax(null, null, null))),
        R(j => j.Select(t => t.Y).Concat(j.Where(t => t.Y == null).Select(t => t.Y)).Select(y => y == null)),
        R(j => j.Select(t => t.Y).Prepend(new Lax(null, null, null)).Select(y => y == null ? -1 : y.K ?? -2)),
        R(j => j.Select(t => t.Y).Where(y => y != null).DefaultIfEmpty(new Lax(null, null, null)).Select(y => y == null)),
        R(j => j.Select(t => t.Y).Where(y => y == null).DefaultIfEmpty(new Lax("d", 0, null))),
        R(j => j.Select(t => t.Y).DefaultIfEmpty()),
        // Lookups by a key, by the entity, with the entity or a member as the element.
        R(j => Groups(Lookup(j, t => t.Y == null, t => t.Y))),
        R(j => Groups(Lookup(j, t => t.X == null ? -1 : t.X.Id, t => t.Y))),
        R(j => Groups(Lookup(j, t => t.Y, t => t.X == null ? -1 : t.X.Id))),
        R(j => Groups(Lookup(j, t => t.Y == null ? -1 : t.Y.K ?? -2, t => t))),
        R(j => Groups(Lookup(j, t => 1, t => t.Y == null ? "none" : t.Y.Aa))),
        R(j => Groups(Lookup(j, t => t.Y, t => t))),
        R(j => Groups(Lookup(j, t => new { t.Y, K = t.X == null ? -1 : t.X.K }, t => t.X == null ? -1 : t.X.Id))),
        R(j => Groups(Lookup(j.Select(t => t.Y), y => y, y => y == null))),
        R(j => Groups(Lookup(j.Where(t => t.Y != null).Select(t => t.Y), y => y.K, y => y))),
        // Choices whose result is the entity or one made of nulls.
        R(j => j.Select(t => t.Y == null ? null : t.Y)),
        R(j => j.Select(t => t.X != null && t.X.Id > 1 ? t.Y : new Lax(null, null, null))),
        R(j => j.Select(t => t.Y != null ? t.Y : new Lax(null, null, null)).Select(y => y == null)),
        R(j => j.Select(t => t.Y ?? new Lax(null, null, null))),
        R(j => j.Select(t => t.Y ?? (t.X == null ? null : new Lax(t.X.S, t.X.K, null)))),
        R(j => j.Select(t => new { Y = t.X == null ? t.Y : null }).Distinct()),
        R(j => j.Select(t => t.X == null || t.X.Id > 2 ? null : t.Y).GroupBy(y => y).Select(g => new { g.Key, N = g.Count() })),
        // Lets of the entity and of a choice that may be null.
        R(j => from t in j let m = t.Y == null ? null : new Lax(t.Y.Aa, t.Y.K, 1.0) select m == null),
        R(j => from t in j let m = t.Y == null ? null : new Lax(t.Y.Aa, t.Y.K, 1.0) select m),
        R(j => from t in j let m = t.Y ?? new Lax(null, -1, null) where m.K != 0 select new { m, t.Y }),
        R(j => from t in j let y = t.Y where y == null || y.V == null select y),
    ];

    private enum Kind { Same, Refused, Throws, Differs, RefThrows }

    private static (Sale[], Lax[]) Make(Random r)
    {
        T Pick<T>(T[] values) => values[r.Next(values.Length)];
        Sale[] q = [.. Enumerable.Range(0, Pick([0, 1, 3, 5])).Select(i => new Sale(i, r.Next(0, 5), null, 1.0, null, "a", null, Level.Low, true, new(2024, 1, 1)))];
        Lax[] p = [.. Enumerable.Range(0, Pick([0, 1, 3, 5])).Select(_ => r.Next(5) switch
        {
            0 or 1 => new Lax(null, null, null),
            2 => new Lax(null, r.Next(0, 5), null),
            3 => new Lax(Pick<string?>([null, "a", "b"]), null, Pick<double?>([null, 1.0])),
            _ => new Lax(Pick<string?>([null, "a"]), r.Next(0, 5), Pick<double?>([null, 2.0])),
        })];
        return (q, p);
    }

    private static (Kind, string, string) Run(Sale[] q, Lax[] p, Way way, Read read)
    {
        string want;
        try { want = Sorted(read.Run(way.Run(q.AsQueryable(), p.AsQueryable()), p.AsQueryable())); }
        catch (Exception e) { return (Kind.RefThrows, Steps.Cause(e).GetType().Name, ""); }
        using DataFrame qd = DataFrame.From<Sale>(q), pd = DataFrame.From<Lax>(p);
        try
        {
            string got = Sorted(read.Run(way.Run(qd.AsQueryable<Sale>(), pd.AsQueryable<Lax>()), pd.AsQueryable<Lax>()));
            return (got == want ? Kind.Same : Kind.Differs, want, got);
        }
        catch (Exception e)
        {
            var cause = Steps.Cause(e);
            return (cause is PolarsPushdownException ? Kind.Refused : Kind.Throws, want, $"{cause.GetType().Name}: {cause.Message.ReplaceLineEndings(" ")}");
        }
        finally { NeverNulls.Check(); }

        static string Sorted(object? value) => value is System.Collections.IEnumerable e and not string
            ? "[" + string.Join("; ", e.Cast<object?>().Select(Steps.Text).Order(StringComparer.Ordinal)) + "]"
            : Steps.Text(value);
    }

    public static void Run(long seed, int times, bool showRefused)
    {
        Dictionary<Kind, int> kinds = [];
        Dictionary<string, (int Count, string Report)> found = [];
        for (int t = 0; t < times; t++)
            for (int w = 0; w < Ways.Length; w++)
                for (int e = 0; e < Reads.Length; e++)
                {
                    Random r = new(unchecked((int)(seed * 1_000_003 + (t * Ways.Length + w) * Reads.Length + e)));
                    var (q, p) = Make(r);
                    var (kind, want, got) = Run(q, p, Ways[w], Reads[e]);
                    kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
                    if (kind == Kind.RefThrows && Environment.GetEnvironmentVariable("FUZZ_REFTHROWS") == "1") Console.WriteLine($"RefThrows {want} {Ways[w].Name} => {Reads[e].Name}");
                    if (kind is Kind.Same or Kind.RefThrows || kind == Kind.Refused && !showRefused) continue;
                    string key = $"{kind} {Ways[w].Name}\n  => {Reads[e].Name}";
                    found[key] = found.TryGetValue(key, out var known)
                        ? known with { Count = known.Count + 1 }
                        : (1, $"{key}\n  q {Steps.List(q)}\n  p {Steps.List(p)}\n  want {Cut(want)}\n  got  {Cut(got)}");
                }
        Console.WriteLine($"LOOSE seed={seed} times={times} {string.Join(" ", kinds.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"))}; {found.Count} findings");
        foreach (var (n, report) in found.Values.OrderByDescending(f => f.Count)) Console.WriteLine($"\n--- x{n} {report}");

        static string Cut(string text) => text.Length > 600 ? text[..600] + ".." : text;
    }
}
