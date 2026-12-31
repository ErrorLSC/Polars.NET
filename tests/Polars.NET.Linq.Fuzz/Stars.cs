#nullable disable warnings
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Kaminari.Samidare.IR;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;
using static Polars.NET.Linq.Fuzz.Joins;
using Pl = Polars.CSharp.Polars;

namespace Polars.NET.Linq.Fuzz;

// Every column has a name of its own, as in TPC-DS: the optimizer's star rules match columns by name.
public record Fact(int FId, int FCust, int? FStore, int FItem, DateOnly FDay, int Qty, double Amount, decimal Price, string? Note);
public record Cust(int CId, Level CLevel, bool CVip, string? CCity, int? CAge);
public record Store(int SId, string SName, int? SRegion);
public record Item(int IId, string IName, int? ICat);
public record Category(int GId, string GName, int? GParent);
public record DateDim(DateOnly DDay, int DWeek, string DName, bool DHoliday);

/// <summary>A fact and its dimensions, each of which may be missing: a customer, a store, an item, the item's category, a day.</summary>
public record Star(Fact F, Cust? A, Store? B, Item? K, Category? P, DateDim? D);

/// <summary>
/// Star and snowflake joins: a fact table and five dimensions (a customer, a store, an item with its category, a day), joined in
/// random order and ways, filtered on dimension columns and ended by groupings on dimension attributes, Distinct, OrderBy with Take
/// or a count; or whole queries written in query syntax as TPC-DS writes them. Most cases have thousands of facts and dimensions of
/// 10–300 rows, sizes at which the optimizer's rules that read row estimates (join order, semi join reduction, eager aggregation)
/// change the plan; half run with unstable ordering, which frees the joins to be reordered, and compare sequences as multisets. The
/// run counts the shapes each rule changed: a rule that never fired was not tested. Usage: <c>stars &lt;seed&gt; &lt;count&gt;
/// [show-refused]</c>, <c>stars-each &lt;seed&gt; &lt;times&gt; [show-refused]</c>, <c>stars-plan &lt;start&gt; &lt;end&gt; [stage..]</c>
/// (start -1: a whole query).
/// </summary>
public static class Stars
{
    private sealed record Src(IQueryable<Fact> F, IQueryable<Cust> A, IQueryable<Store> B, IQueryable<Item> K, IQueryable<Category> P, IQueryable<DateDim> D);
    private sealed record Data(Fact[] Facts, Cust[] Custs, Store[] Stores, Item[] Items, Category[] Categories, DateDim[] Days);
    private sealed record Start(string Name, Func<Src, IQueryable<Star>> Run);
    private sealed record Stage(string Name, Func<IQueryable<Star>, Src, IQueryable<Star>> Run);
    private sealed record End(string Name, Func<IQueryable<Star>, Src, object?> Run);

    private static Start B(Func<Src, IQueryable<Star>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["s => ".Length..], run);
    private static Stage P(Func<IQueryable<Star>, Src, IQueryable<Star>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(j, s) => ".Length..], run);
    private static End E(Func<IQueryable<Star>, Src, object?> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(j, s) => ".Length..], run);

    private static readonly DateOnly First = new(2024, 1, 1);
    private static readonly DateOnly From = new(2024, 1, 8), To = new(2024, 1, 22);
    private static readonly int[] SomeItems = [1, 2, 3, 7];

    /// <summary>Where the rows come from: the facts alone, or a star written in query syntax.</summary>
    private static readonly Start[] Starts =
    [
        B(s => s.F.Select(f => new Star(f, null, null, null, null, null))),
        B(s => from f in s.F join a in s.A on f.FCust equals a.CId join b in s.B on f.FStore equals (int?)b.SId join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay select new Star(f, a, b, k, null, d)),
        B(s => from f in s.F join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay where d.DWeek == 2 && d.DHoliday select new Star(f, null, null, k, null, d)),
        B(s => from f in s.F join a in s.A on f.FCust equals a.CId join b in s.B on f.FStore equals (int?)b.SId join k in s.K on f.FItem equals k.IId join p in s.P on k.ICat equals (int?)p.GId where p.GName == "g0" select new Star(f, a, b, k, p, null)),
        B(s => from d in s.D where d.DWeek == 1 join f in s.F on d.DDay equals f.FDay join k in s.K on f.FItem equals k.IId where k.IName == "i1" && k.ICat == 0 select new Star(f, null, null, k, null, d)),
        B(s => from f in s.F where s.K.Where(k => k.IName == "i2" && k.ICat != null).Select(k => k.IId).Contains(f.FItem) join d in s.D on f.FDay equals d.DDay select new Star(f, null, null, null, null, d)),
        B(s => from f in s.F join b in s.B on f.FStore equals (int?)b.SId into bs from b in bs.DefaultIfEmpty() where b != null && b.SRegion == 2 select new Star(f, null, b, null, null, null)),
        B(s => from f in s.F join a in s.A on f.FCust equals a.CId into xs from a in xs.DefaultIfEmpty() join d in s.D on f.FDay equals d.DDay into ds from d in ds.DefaultIfEmpty() where a.CLevel == Level.High && d.DName == "mon" select new Star(f, a, null, null, null, d)),
        B(s => from f in s.F where !s.B.Any(b => b.SId == f.FStore && b.SRegion == null) join k in s.K on f.FItem equals k.IId select new Star(f, null, null, k, null, null)),
        B(s => from f in s.F join a in s.A on f.FCust equals a.CId join k in s.K on f.FItem equals k.IId where a.CAge == 1 && a.CCity == "a" && SomeItems.Contains(k.IId) select new Star(f, a, null, k, null, null)),
        B(s => from f in s.F join d in s.D on f.FDay equals d.DDay join b in s.B on f.FStore equals (int?)b.SId where d.DDay >= From && d.DDay < To && b.SName == "one" select new Star(f, null, b, null, null, d)),
        B(s => s.F.Join(s.K.Where(k => k.IName == "i3" && k.ICat == 1), f => f.FItem, k => k.IId, (f, k) => new { f, k }).Join(s.A, p => p.f.FCust, a => a.CId, (p, a) => new Star(p.f, a, null, p.k, null, null))),
        B(s => from k in s.K join p in s.P on k.ICat equals (int?)p.GId join f in s.F on k.IId equals f.FItem where p.GName == "g1" && p.GParent == null select new Star(f, null, null, k, p, null)),
        B(s => from f in s.F join k in s.K on f.FItem equals k.IId join p in s.P on k.ICat equals (int?)p.GId join d in s.D on f.FDay equals d.DDay where p.GParent == 0 && d.DHoliday select new Star(f, null, null, k, p, d)),
    ];

    private static IEnumerable<Stage> Ways<T, K>((string Name, Func<Src, IQueryable<T>> Of)[] tables, Expression<Func<Star, K>> outer, Expression<Func<T, K>> inner,
        Expression<Func<Star, T, Star>> make, Expression<Func<T, int>> order, bool equatable = true,
        [CallerArgumentExpression(nameof(outer))] string outerName = "", [CallerArgumentExpression(nameof(inner))] string innerName = "")
    {
        foreach (var (table, of) in tables)
            foreach (var way in (Way[])[Way.Inner, Way.GroupLeft, Way.LeftJoin, Way.Correlated, Way.Lateral, Way.Semi, Way.Anti])
                // `==` of objects compares references: only keys of values are written as a condition.
                if (equatable || way is Way.Inner or Way.GroupLeft or Way.LeftJoin)
                    yield return new($"{way} {table} on {outerName} == {innerName}", (j, s) => Join(way, j, of(s), outer, inner, make, order, (r, t) => true, captured: false));
    }

    /// <summary>The dimensions joined in: all rows, or those of a selective filter (two equalities, an IN list, a range).</summary>
    private static readonly (string Name, Func<Src, IQueryable<Cust>> Of)[] Custs =
    [
        ("a", s => s.A), ("a.Where(a => a.CLevel == Level.High && a.CVip)", s => s.A.Where(a => a.CLevel == Level.High && a.CVip)), ("a.Where(a => a.CAge == 1 && a.CCity == \"a\")", s => s.A.Where(a => a.CAge == 1 && a.CCity == "a")),
    ];

    private static readonly (string Name, Func<Src, IQueryable<Store>> Of)[] Stores =
    [
        ("b", s => s.B), ("b.Where(b => b.SName == \"one\" && b.SRegion == 2)", s => s.B.Where(b => b.SName == "one" && b.SRegion == 2)),
    ];

    private static readonly (string Name, Func<Src, IQueryable<Item>> Of)[] Items =
    [
        ("k", s => s.K), ("k.Where(k => k.IName == \"i1\" && k.ICat == 0)", s => s.K.Where(k => k.IName == "i1" && k.ICat == 0)), ("k.Where(k => SomeItems.Contains(k.IId))", s => s.K.Where(k => SomeItems.Contains(k.IId))),
    ];

    private static readonly (string Name, Func<Src, IQueryable<Category>> Of)[] Categories =
    [
        ("p", s => s.P), ("p.Where(p => p.GName == \"g0\" && p.GParent != null)", s => s.P.Where(p => p.GName == "g0" && p.GParent != null)),
    ];

    private static readonly (string Name, Func<Src, IQueryable<DateDim>> Of)[] Days =
    [
        ("d", s => s.D), ("d.Where(d => d.DWeek == 2 && d.DHoliday)", s => s.D.Where(d => d.DWeek == 2 && d.DHoliday)), ("d.Where(d => d.DDay >= From && d.DDay < To)", s => s.D.Where(d => d.DDay >= From && d.DDay < To)),
    ];

    private static readonly Stage[] Attach =
    [
        .. Ways(Custs, r => r.F.FCust, a => a.CId, (r, a) => new Star(r.F, a, r.B, r.K, r.P, r.D), a => a.CId),
        .. Ways(Stores, r => r.F.FStore, b => (int?)b.SId, (r, b) => new Star(r.F, r.A, b, r.K, r.P, r.D), b => b.SId),
        .. Ways(Items, r => r.F.FItem, k => k.IId, (r, k) => new Star(r.F, r.A, r.B, k, r.P, r.D), k => k.IId),
        // The snowflake: the category of the item joined.
        .. Ways(Categories, r => r.K == null ? null : r.K.ICat, p => (int?)p.GId, (r, p) => new Star(r.F, r.A, r.B, r.K, p, r.D), p => p.GId),
        .. Ways(Days, r => r.F.FDay, d => d.DDay, (r, d) => new Star(r.F, r.A, r.B, r.K, r.P, d), d => d.DDay.DayNumber),
        .. Ways(Days, r => new { r.F.FDay, H = true }, d => new { FDay = d.DDay, H = d.DHoliday }, (r, d) => new Star(r.F, r.A, r.B, r.K, r.P, d), d => d.DDay.DayNumber, equatable: false),
    ];

    /// <summary>Steps over the joined rows.</summary>
    private static readonly Stage[] Over =
    [
        P((j, s) => j.Where(r => r.B != null && r.B.SRegion == 2)), P((j, s) => j.Where(r => r.K == null || r.K.IName != "i1")), P((j, s) => j.Where(r => r.F.Qty > 4)),
        P((j, s) => j.Where(r => r.D != null && r.D.DHoliday)), P((j, s) => j.Where(r => r.A != null && r.A.CLevel == Level.High && r.A.CVip)), P((j, s) => j.Where(r => SomeItems.Contains(r.F.FItem))),
        P((j, s) => j.Where(r => r.F.FDay >= From && r.F.FDay < To)), P((j, s) => j.Where(r => s.K.Any(k => k.ICat == r.F.FItem))), P((j, s) => j.Where(r => r.P == null || r.P.GName == "g0")),
        P((j, s) => j.OrderBy(r => r.F.Amount).ThenBy(r => r.F.FId)), P((j, s) => j.OrderByDescending(r => r.F.Price).ThenBy(r => r.F.FId).Take(40)), P((j, s) => j.Take(100)),
        P((j, s) => j.Select(r => new Star(r.F, r.A, null, r.K, r.P, r.D))), P((j, s) => j.Distinct()), P((j, s) => j.Concat(j.Where(r => r.F.Qty == 1))),
        P((j, s) => from a in j join b in j on a.F.FId equals b.F.FId select new Star(a.F, a.A, b.B, a.K, b.P, a.D)),
        P((j, s) => j.Where(r => s.F.Count(z => z.FCust == r.F.FCust) > 15)),
    ];

    private static readonly End[] Ends =
    [
        E((j, s) => j), E((j, s) => j.Count()), E((j, s) => j.Sum(r => r.F.Qty)), E((j, s) => j.Max(r => (decimal?)r.F.Price)),
        E((j, s) => j.GroupBy(r => r.K.IName).Select(g => new { g.Key, Q = g.Sum(r => r.F.Qty), N = g.Count(), M = g.Max(r => r.F.Price), P = g.Sum(r => r.F.Price) })),
        E((j, s) => j.GroupBy(r => new { r.D.DWeek, r.B.SName }).Select(g => new { g.Key, Q = g.Sum(r => r.F.Qty), L = g.Min(r => r.F.Amount) })),
        E((j, s) => j.GroupBy(r => r.P.GName).Select(g => new { g.Key, Q = g.Sum(r => (long)r.F.Qty) })),
        E((j, s) => j.Select(r => r.K.IName).Distinct()), E((j, s) => j.Select(r => new { r.B.SName, r.D.DWeek }).Distinct()),
        E((j, s) => j.GroupBy(r => r.A.CLevel).Select(g => new { g.Key, Avg = g.Average(r => r.F.Qty), C = g.Count() })),
        E((j, s) => j.GroupBy(r => r.B == null ? "-" : r.B.SName).Select(g => new { g.Key, H = g.Sum(r => r.D != null && r.D.DHoliday ? r.F.Qty : 0) })),
        E((j, s) => j.GroupBy(r => r.D.DName).Select(g => new { g.Key, H = g.Sum(r => r.D.DHoliday ? r.F.Price : 0m) }).OrderByDescending(x => x.H).ThenBy(x => x.Key).Take(3)),
        E((j, s) => j.GroupBy(r => new { r.K.IName, r.D.DWeek }).Select(g => new { g.Key, Q = g.Sum(r => r.F.Qty) }).Where(x => x.Q > 20)),
        E((j, s) => j.Select(r => new { r.F.FId, B = r.B == null ? null : r.B.SName, K = r.K == null ? null : r.K.IName, D = r.D == null ? -1 : r.D.DWeek })),
        E((j, s) => j.GroupBy(r => r.K.ICat).Select(g => new { g.Key, N = g.Count(), D = g.Select(r => r.F.FDay).Distinct().Count() })),
        E((j, s) => j.GroupBy(r => new { r.A.CLevel, r.K.IName }).Select(g => new { g.Key, Q = g.Sum(r => r.F.Qty), M = g.Min(r => r.F.FId) }).OrderBy(x => x.Key.CLevel).ThenBy(x => x.Key.IName)),
        E((j, s) => j.Where(r => r.D.DWeek < 3).GroupBy(r => r.D.DWeek).Select(g => new { g.Key, Q = g.Sum(r => r.F.Price * r.F.Qty) })),
        E((j, s) => j.OrderBy(r => r.F.FId).Select(r => r.F.FId).Take(30)),
    ];

    /// <summary>Whole queries in query syntax, written as TPC-DS writes a star: groupings read the tables' columns, not entities of a row.</summary>
    private static readonly End[] Wholes =
    [
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay group f by k.IName into g select new { g.Key, Q = g.Sum(f => f.Qty), N = g.Count(), M = g.Max(f => f.Price) }),
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay where d.DWeek == 2 && d.DHoliday group f by k.IName into g select new { g.Key, Q = g.Sum(f => f.Qty) }),
        E((j, s) => from f in s.F join a in s.A on f.FCust equals a.CId join b in s.B on f.FStore equals (int?)b.SId join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay
                    where d.DWeek == 1 && b.SName == "one" && b.SRegion == 2 select new { f.FId, a.CLevel, b.SName, k.ICat, d.DHoliday }),
        // Aggregates that split exactly (no checked sum): eager aggregation.
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId group f by k.IName into g select new { g.Key, N = g.Count(), L = g.Min(f => f.Price), M = g.Max(f => f.Amount) }),
        E((j, s) => from f in s.F join b in s.B on f.FStore equals (int?)b.SId join d in s.D on f.FDay equals d.DDay group f by new { b.SName, d.DWeek } into g select new { g.Key, N = g.Count(), M = g.Min(f => f.Amount) }),
        E((j, s) => from f in s.F join a in s.A on f.FCust equals a.CId join k in s.K on f.FItem equals k.IId where k.IName == "i1" group f by a.CLevel into g select new { g.Key, N = g.Count(), P = g.Sum(f => f.Price) }),
        E((j, s) => (from f in s.F join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay select new { k.IName, d.DWeek }).Distinct()),
        E((j, s) => (from f in s.F join d in s.D on f.FDay equals d.DDay select d.DName).Distinct()),
        // The snowflake.
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId join p in s.P on k.ICat equals (int?)p.GId where p.GName == "g1" group f by new { k.IName, p.GName } into g select new { g.Key, N = g.Count(), M = g.Max(f => f.Price) }),
        E((j, s) => from p in s.P join k in s.K on p.GId equals k.ICat join f in s.F on k.IId equals f.FItem join d in s.D on f.FDay equals d.DDay where p.GParent == null && d.DHoliday group f by p.GName into g select new { g.Key, N = g.Count() }),
        // Outer joins a filter makes inner, and anti joins written as outer joins.
        E((j, s) => from f in s.F join b in s.B on f.FStore equals (int?)b.SId into bs from b in bs.DefaultIfEmpty() where b != null && b.SName == "one" group f by b.SRegion into g select new { g.Key, N = g.Count() }),
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId into ks from k in ks.DefaultIfEmpty() where k == null select new { f.FId, f.FItem }),
        E((j, s) => (from f in s.F join a in s.A on f.FCust equals a.CId into xs from a in xs.DefaultIfEmpty() where a == null group f by f.FDay into g select new { g.Key, N = g.Count() }).Count()),
        E((j, s) => from f in s.F where !s.K.Any(k => k.IId == f.FItem) join d in s.D on f.FDay equals d.DDay group f by d.DWeek into g select new { g.Key, N = g.Count() }),
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId into ks from k in ks.DefaultIfEmpty() join d in s.D on f.FDay equals d.DDay where k == null && d.DHoliday && d.DWeek == 1 select f.FId),
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId into ks from k in ks.DefaultIfEmpty() join p in s.P on (k == null ? null : k.ICat) equals (int?)p.GId where p.GName == "g1" group f by p.GId into g select new { g.Key, N = g.Count() }),
        E((j, s) => from f in s.F join b in s.B on f.FStore equals (int?)b.SId into bs from b in bs.DefaultIfEmpty() join d in s.D on f.FDay equals d.DDay join a in s.A on (b == null ? null : b.SRegion) equals a.CAge select new { f.FId, a.CId, d.DWeek }),
        // IN and EXISTS.
        E((j, s) => from f in s.F where s.K.Where(k => k.IName == "i2" && k.ICat != null).Select(k => k.IId).Contains(f.FItem) join a in s.A on f.FCust equals a.CId group f by a.CLevel into g select new { g.Key, N = g.Count() }),
        E((j, s) => from a in s.A where a.CLevel == Level.High && a.CVip && s.F.Any(f => f.FCust == a.CId && f.Qty > 7) select a.CId),
        // A query read twice, and channels united before a grouping.
        E((j, s) => Shared(s)),
        E((j, s) => (from f in s.F where f.Note == "a" group f by f.FItem into g select new { g.Key, N = g.Count() }).Concat(from f in s.F where f.Note == "b" group f by f.FItem into g select new { g.Key, N = g.Count() })
                    .GroupBy(x => x.Key).Select(g => new { g.Key, N = g.Sum(x => x.N) })),
        E((j, s) => (from f in s.F where f.Note == "a" group f by f.FItem into g select new { g.Key, P = g.Sum(f => f.Price), Q = 0m, M = g.Max(f => f.Qty) })
                    .Concat(from f in s.F join d in s.D on f.FDay equals d.DDay where d.DHoliday group f by f.FItem into g select new { g.Key, P = 0m, Q = g.Sum(f => f.Price), M = g.Max(f => f.Qty) })
                    .GroupBy(x => x.Key).Select(g => new { g.Key, P = g.Sum(x => x.P), Q = g.Sum(x => x.Q), M = g.Max(x => x.M) })),
        // Ordered and counted stars.
        E((j, s) => (from f in s.F join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay where d.DHoliday group f by k.IName into g select new { g.Key, Q = g.Sum(f => f.Price) }).OrderByDescending(x => x.Q).ThenBy(x => x.Key).Take(3)),
        E((j, s) => (from f in s.F join a in s.A on f.FCust equals a.CId join b in s.B on f.FStore equals (int?)b.SId join d in s.D on f.FDay equals d.DDay where b.SRegion == 2 && d.DWeek == 1 select f).Count()),
        E((j, s) => from f in s.F join k in s.K on f.FItem equals k.IId group f by k.IName into g where g.Count() > 50 select new { g.Key, A = g.Average(f => f.Amount) }),
        E((j, s) => (from f in s.F join a in s.A on f.FCust equals a.CId join b in s.B on f.FStore equals (int?)b.SId join k in s.K on f.FItem equals k.IId join d in s.D on f.FDay equals d.DDay
                     where d.DWeek == 1 && b.SName == "one" && b.SRegion == 2 select new { f.FId, a.CLevel, k.IName }).OrderBy(x => x.FId)),
        // Facts joined with facts, filtered by a selective dimension: semi join reduction, also on a composite key.
        E((j, s) => from f in s.F join z in s.F on new { f.FCust, f.FDay } equals new { z.FCust, z.FDay } where f.FId < z.FId join k in s.K on z.FItem equals k.IId where k.IName == "i1" && k.ICat == 0 select new { f.FId, Z = z.FId }),
        E((j, s) => from f in s.F join z in s.F on f.FCust equals z.FCust join d in s.D on z.FDay equals d.DDay where d.DWeek == 2 && d.DHoliday && f.FId != z.FId select new { f.FId, Z = z.FId }),
        E((j, s) => from f in s.F where f.Qty == 9 && f.Note == "a" join z in (from z in s.F join a in s.A on z.FCust equals a.CId where a.CVip && a.CLevel == Level.Low select z) on f.FCust equals z.FCust select new { f.FId, Z = z.FId }),
        // Correlated subqueries and laterals over few outer rows.
        E((j, s) => from k in s.K where k.IName == "i3" select new { k.IId, N = s.F.Count(f => f.FItem == k.IId && f.Qty > 5) }),
        E((j, s) => from a in s.A.Where(a => a.CLevel == Level.High && a.CVip) from f in s.F.Where(f => f.FCust == a.CId).OrderByDescending(f => f.Price).ThenBy(f => f.FId).Take(1) select new { a.CId, f.Price }),
    ];

    /// <summary>A grouping read twice: a common subplan.</summary>
    private static IQueryable<object> Shared(Src s)
    {
        var top = from f in s.F join k in s.K on f.FItem equals k.IId group f by k.ICat into g select new { g.Key, N = g.Count() };
        return from x in top join y in top on x.N equals y.N where x.Key != y.Key select (object)new { A = x.Key, B = y.Key };
    }

    /// <summary>The tables as frames.</summary>
    private sealed class Frames(Data data) : IDisposable
    {
        private readonly DataFrame _facts = DataFrame.From<Fact>(data.Facts), _custs = DataFrame.From<Cust>(data.Custs), _stores = DataFrame.From<Store>(data.Stores),
            _items = DataFrame.From<Item>(data.Items), _categories = DataFrame.From<Category>(data.Categories), _days = DataFrame.From<DateDim>(data.Days);

        public Src Src => new(_facts.AsQueryable<Fact>(), _custs.AsQueryable<Cust>(), _stores.AsQueryable<Store>(), _items.AsQueryable<Item>(), _categories.AsQueryable<Category>(), _days.AsQueryable<DateDim>());

        public void Dispose()
        {
            foreach (var frame in (DataFrame[])[_facts, _custs, _stores, _items, _categories, _days]) frame.Dispose();
        }
    }

    private static Data Make(Random r, bool big)
    {
        T Pick<T>(T[] values) => values[r.Next(values.Length)];
        int custs = big ? r.Next(50, 300) : r.Next(0, 5), stores = big ? r.Next(5, 20) : r.Next(0, 4), items = big ? r.Next(10, 60) : r.Next(0, 5);
        int categories = big ? r.Next(4, 12) : r.Next(0, 4), days = big ? r.Next(20, 60) : r.Next(0, 6), facts = big ? r.Next(2000, 5000) : Pick([0, 1, 4, 8]);
        Cust[] cust = [.. Enumerable.Range(0, custs).Select(i => new Cust(i, Pick([Level.Low, Level.Mid, Level.High]), r.Next(2) == 0, Pick<string?>([null, "a", "b", "two"]), Pick<int?>([null, 0, 1, 2, 3])))];
        Store[] store = [.. Enumerable.Range(0, stores).Select(i => new Store(i, Pick(["one", "two", "three"]), Pick<int?>([null, 1, 2, 3])))];
        // Some items have no category or one that is missing; a category's parent is an earlier one, or none.
        Item[] item = [.. Enumerable.Range(0, items).Select(i => new Item(i, $"i{r.Next(0, 5)}", r.Next(6) == 0 ? null : r.Next(0, categories + 1)))];
        Category[] category = [.. Enumerable.Range(0, categories).Select(i => new Category(i, $"g{r.Next(0, 3)}", i == 0 || r.Next(3) == 0 ? null : r.Next(0, i)))];
        // Days of the calendar, some left out.
        DateDim[] day = [.. Enumerable.Range(0, days).Where(_ => r.Next(8) != 0).Select(i => new DateDim(First.AddDays(i), i / 7, Pick(["mon", "tue", "sat"]), r.Next(5) == 0))];
        // Keys of the facts: some match no dimension row.
        Fact[] fact = [.. Enumerable.Range(0, facts).Select(i => new Fact(i, r.Next(0, custs + 3), r.Next(6) == 0 ? null : r.Next(0, stores + 1), r.Next(0, items + 2), First.AddDays(r.Next(0, days + 5)),
            r.Next(1, 10), Pick([0.5, 1.0, 1.5, 2.0, 2.5]), Pick([1.25m, 2.5m, 10m, 0.1m]), Pick<string?>([null, "a", "b"])))];
        return new(fact, cust, store, item, category, day);
    }

    private enum Kind { Same, Refused, Throws, Order, Differs, RefThrows }

    /// <summary>The outcome of a shape; with <paramref name="unstable"/> the provider may order rows as it likes (AllowUnstableOrdering),
    /// which frees the optimizer to reorder joins, and a sequence is compared as a multiset.</summary>
    private static (Kind Kind, string Want, string Got) Run(Data data, Start start, IReadOnlyList<Stage> stages, End end, bool unstable, HashSet<string>? fired = null)
    {
        object? Over(Src s) => end.Run(stages.Aggregate(start.Run(s), (rows, stage) => stage.Run(rows, s)), s);
        string Text(object? value) => unstable && value is System.Collections.IEnumerable items and not string
            ? $"[{string.Join("; ", items.Cast<object?>().Select(Steps.Text).Order(StringComparer.Ordinal))}]"
            : Steps.Text(value);
        string want;
        try { want = Text(Over(new(data.Facts.AsQueryable(), data.Custs.AsQueryable(), data.Stores.AsQueryable(), data.Items.AsQueryable(), data.Categories.AsQueryable(), data.Days.AsQueryable()))); }
        catch (Exception e) { return (Kind.RefThrows, Steps.Cause(e).GetType().Name, ""); }
        using var frames = new Frames(data);
        if (fired is not null) OptimizerProbe.observer = name => fired.Add(name);
        using var scope = unstable ? Pl.Config.SetAllowUnstableOrdering().BeginScope() : null;
        try
        {
            string got = Text(Over(frames.Src));
            return (got == want ? Kind.Same : Sorted(got) == Sorted(want) ? Kind.Order : Kind.Differs, want, got);
        }
        catch (Exception e)
        {
            var cause = Steps.Cause(e);
            return (cause is PolarsPushdownException ? Kind.Refused : Kind.Throws, want, $"{cause.GetType().Name}: {cause.Message.ReplaceLineEndings(" ")}");
        }
        finally
        {
            OptimizerProbe.observer = null;
            NeverNulls.Check();
        }

        static string Sorted(string text) => string.Concat(text.Order());
    }

    /// <summary>The smallest of the stages and rows with the same kind of outcome: rows are left out in halves, then quarters, down to one.</summary>
    private static (Data, List<Stage>) Shrink(Data data, Start start, List<Stage> stages, End end, bool unstable, Kind kind)
    {
        bool Holds(Data d, List<Stage> s) => Run(d, start, s, end, unstable).Kind == kind;
        for (int i = stages.Count - 1; i >= 0; i--)
            if ((List<Stage>)[.. stages.Where((_, k) => k != i)] is var fewer && Holds(data, fewer)) stages = fewer;
        for (int pass = 0; pass < 2; pass++)
        {
            data = data with { Facts = Fewer(data.Facts, rows => Holds(data with { Facts = rows }, stages)) };
            data = data with { Custs = Fewer(data.Custs, rows => Holds(data with { Custs = rows }, stages)) };
            data = data with { Stores = Fewer(data.Stores, rows => Holds(data with { Stores = rows }, stages)) };
            data = data with { Items = Fewer(data.Items, rows => Holds(data with { Items = rows }, stages)) };
            data = data with { Categories = Fewer(data.Categories, rows => Holds(data with { Categories = rows }, stages)) };
            data = data with { Days = Fewer(data.Days, rows => Holds(data with { Days = rows }, stages)) };
        }
        return (data, stages);

        // Single rows are tried only among a few hundred: a shape that needs thousands of rows would take minutes.
        static T[] Fewer<T>(T[] rows, Func<T[], bool> holds)
        {
            for (int size = Math.Max(1, rows.Length / 2); size >= Math.Max(1, rows.Length / 100); size /= 2)
            {
                for (int at = rows.Length - size; at >= 0; at -= size)
                    if ((T[])[.. rows[..at], .. rows[(at + size)..]] is var fewer && holds(fewer)) rows = fewer;
                if (size == 1) break;
            }
            return rows;
        }
    }

    /// <summary>The plan of one shape over large data, with the rules that changed it: <c>stars-plan &lt;start&gt; &lt;end&gt; [stage..]</c>, stages
    /// numbered over Attach then Over.</summary>
    public static void Plan(int start, int end, int[] stages)
    {
        var data = Make(new Random(1), big: true);
        using var frames = new Frames(data);
        var s = frames.Src;
        Stage[] all = [.. Attach, .. Over];
        if (start < 0) { Show(Wholes[end].Name, Wholes[end].Run(null, s)); return; }
        Console.WriteLine($"{Starts[start].Name}{string.Concat(stages.Select(i => $"\n  -> {all[i].Name}"))}\n  => {Ends[end].Name}");
        var rows = stages.Aggregate(Starts[start].Run(s), (rows, i) => all[i].Run(rows, s));
        Show("", Ends[end].Run(rows, s));

        // The end's query before it runs: an end that is a query is run by the probe's observer only.
        static void Show(string name, object? end)
        {
            Console.WriteLine(name);
            if (end is not IQueryable query) { Console.WriteLine("the end is no query"); return; }
            HashSet<string> fired = [];
            OptimizerProbe.observer = name => fired.Add(name);
            var explainable = (Kaminari.Samidare.IQueryExplainable)query;
            Console.WriteLine($"IR before:\n{explainable.ExplainLogicalPlan()}");
            var inspection = explainable.InspectPlan(true);
            Console.WriteLine($"IR optimized:\n{inspection.LogicalPlan?.Value}\n{inspection.NativePlan}");
            OptimizerProbe.observer = null;
            Console.WriteLine($"fired: {string.Join(" ", fired)}");
        }
    }

    /// <summary>The optimizer passes whose changes a run counts.</summary>
    internal static readonly string[] Watched =
        ["CommonSubplanSharing", "StructFieldFolding", "MissingSideGuards", "OuterJoinSimplification", "AntiJoinRecognition", "EagerAggregation", "UnionAggregateFlattening", "GroupingSetsCascade", "JoinReordering", "SemiJoinReduction", "RedundantSorts"];

    public static void Run(long seed, int count, bool showRefused, bool each = false)
    {
        Dictionary<Kind, int> kinds = [];
        Dictionary<string, int> rules = [];
        Dictionary<string, (int Count, string Report)> findings = [];
        Dictionary<string, (int Count, string Report)> refusals = [];
        // Every start, stage, end and whole query alone, with stable and unstable ordering.
        (Start, List<Stage>, End)[] alone = each
            ? [.. Starts.Select(start => (start, new List<Stage>(), Ends[0])), .. Attach.Concat(Over).Select(stage => (Starts[0], new List<Stage> { stage }, Ends[0])),
                .. Ends.Select(end => (Starts[1], new List<Stage>(), end)), .. Wholes.Select(whole => (Starts[0], new List<Stage>(), whole))]
            : [];
        for (int i = 0; i < (each ? 2 * count * alone.Length : count); i++)
        {
            Random r = new(unchecked((int)(seed * 1_000_003 + i)));
            var data = Make(r, big: r.Next(4) != 0);
            bool unstable = each ? i / alone.Length % 2 == 1 : r.Next(2) == 0;
            var (start, stages, end) = each ? alone[i % alone.Length] : Chosen(r, unstable);
            HashSet<string> fired = [];
            var (kind, _, _) = Run(data, start, stages, end, unstable, fired);
            kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
            if (kind != Kind.RefThrows)
                foreach (var rule in fired) rules[rule] = rules.GetValueOrDefault(rule) + 1;
            if (kind is Kind.Same or Kind.RefThrows || kind == Kind.Refused && !showRefused) continue;
            (data, stages) = Shrink(data, start, stages, end, unstable, kind);
            var (_, want, got) = Run(data, start, stages, end, unstable);
            string shape = $"{(unstable ? "[unstable] " : "")}{start.Name}{string.Concat(stages.Select(s => $"\n     -> {s.Name}"))}\n  => {end.Name}";
            var into = kind == Kind.Refused ? refusals : findings;
            string key = kind + shape;
            into[key] = into.TryGetValue(key, out var known)
                ? known with { Count = known.Count + 1 }
                : (1, $"{kind} (seed {seed}, case {i})\n     {shape}\n  f {Steps.List(data.Facts)}\n  a {Steps.List(data.Custs)}\n  b {Steps.List(data.Stores)}\n  k {Steps.List(data.Items)}\n  p {Steps.List(data.Categories)}\n  d {Steps.List(data.Days)}\n  want {Cut(want)}\n  got  {Cut(got)}");
        }
        Console.WriteLine($"STARS seed={seed} count={count} {string.Join(" ", kinds.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"))}; {findings.Count} findings, {refusals.Count} refused shapes");
        Console.WriteLine($"rules (shapes changed): {string.Join(" ", Watched.Select(w => $"{w}={rules.GetValueOrDefault(w)}"))}");
        foreach (var (n, report) in findings.Values.Concat(refusals.Values).OrderByDescending(f => f.Count)) Console.WriteLine($"\n--- x{n} {report}");

        // A whole query in a quarter of the cases. With unstable ordering, no step takes rows of an order that may tie.
        static (Start, List<Stage>, End) Chosen(Random r, bool unstable)
        {
            if (r.Next(4) == 0) return (Starts[0], [], Wholes[r.Next(Wholes.Length)]);
            var start = r.Next(3) == 0 ? Starts[r.Next(Starts.Length)] : Starts[0];
            Stage[] over = unstable ? [.. Over.Where(o => !o.Name.Contains(".Take("))] : Over;
            List<Stage> stages = [.. Enumerable.Range(0, r.Next(1, 7)).Select(_ => r.Next(10) < 7 ? Attach[r.Next(Attach.Length)] : over[r.Next(over.Length)])];
            return (start, stages, Ends[r.Next(Ends.Length)]);
        }

        static string Cut(string text) => text.Length > 1500 ? text[..1500] + ".." : text;
    }
}
