#nullable disable warnings
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Kaminari.Samidare.IR;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.NET.Linq.Fuzz;

public record Line(int Id, int SaleId, int? ShopId, double Amount, string? Note);

/// <summary>A row of a grouping's results: its key, count, a sum or extreme and another aggregate.</summary>
public record GSum(int? K, int N, double D, int? M);

/// <summary>A row of joined tables: a sale, and a shop, another sale, a line and a group's results each of which may be missing.</summary>
public record R4(Sale A, Shop? B, Sale? C, Line? D, GSum? G);

/// <summary>
/// Combinations of joins over four tables and the results of groupings: a sale row, then stages that each join one table into a
/// place of the row (B a shop, C another sale, D a line, G a grouping's results), in one of several ways (Join, GroupJoin with DefaultIfEmpty, LeftJoin, a correlated SelectMany,
/// with a condition beside the key, the first row of each, semi and anti joins) on one of several keys (plain, nullable, read from a
/// place an earlier stage filled or left empty, composite), mixed with steps over the joined rows; or a query of several joins
/// written in query syntax, also over groupings' results; ends that group again. Compared with LINQ to Objects in order. Usage: <c>joins &lt;seed&gt; &lt;count&gt; [show-refused]</c>,
/// <c>joins-each &lt;seed&gt; &lt;times&gt; [show-refused]</c> for every stage and end alone.
/// </summary>
public static class Joins
{
    private sealed record Src(IQueryable<Sale> Q, IQueryable<Sale> O, IQueryable<Shop> Y, IQueryable<Line> L);
    private sealed record Data(Sale[] Rows, Sale[] Others, Shop[] Shops, Line[] Lines);
    private sealed record Start(string Name, Func<Src, IQueryable<R4>> Run);
    private sealed record Stage(string Name, Func<IQueryable<R4>, Src, IQueryable<R4>> Run);
    private sealed record End(string Name, Func<IQueryable<R4>, Src, object?> Run);

    private static Start B(Func<Src, IQueryable<R4>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["s => ".Length..], run);
    private static Stage P(Func<IQueryable<R4>, Src, IQueryable<R4>> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(j, s) => ".Length..], run);
    private static End E(Func<IQueryable<R4>, Src, object?> run, [CallerArgumentExpression(nameof(run))] string name = "") => new(name["(j, s) => ".Length..], run);

    private static readonly Sale Extra = new(98, 1, 2, 1.0, null, "e", "e", Level.High, false, new(2024, 3, 1));

    /// <summary>Where the rows come from: one table, or several joined in query syntax.</summary>
    private static readonly Start[] Starts =
    [
        B(s => s.Q.Select(x => new R4(x, null, null, null, null))),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id join z in s.O on k.Id equals z.K select new R4(x, k, z, null, null)),
        B(s => from x in s.Q join d in s.L on x.Id equals d.SaleId join k in s.Y on d.ShopId equals (int?)k.Id select new R4(x, k, null, d, null)),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id into ks from k in ks.DefaultIfEmpty() join d in s.L on x.Id equals d.SaleId into ds from d in ds.DefaultIfEmpty() select new R4(x, k, null, d, null)),
        B(s => from x in s.Q let w = x.K * 2 join z in s.O on w equals z.K where z.D > x.D select new R4(x, null, z, null, null)),
        B(s => from x in s.Q from k in s.Y where k.Id == x.K || k.W == x.N select new R4(x, k, null, null, null)),
        B(s => from x in s.Q join z in s.O on new { x.K, x.B } equals new { z.K, z.B } join k in s.Y on z.N equals k.W select new R4(x, k, z, null, null)),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id into ks select new R4(x, ks.OrderBy(k => k.Id).FirstOrDefault(), null, null, null)),
        B(s => from d in s.L join x in s.Q on d.SaleId equals x.Id join z in s.O on x.K equals z.K into zs from z in zs.DefaultIfEmpty() select new R4(x, null, z, d, null)),
        B(s => from x in s.Q from d in s.L.Where(d => d.SaleId == x.Id).OrderByDescending(d => d.Amount).ThenBy(d => d.Id).Take(1) join k in s.Y on d.ShopId equals (int?)k.Id select new R4(x, k, null, d, null)),
        B(s => s.Q.Join(s.O, x => x.K, z => z.K, (x, z) => new { x, z }).Join(s.Y, p => p.z.N, k => k.W, (p, k) => new R4(p.x, k, p.z, null, null))),
        B(s => from x in s.Q join z in s.O on x.K equals z.K orderby z.Id, x.Id select new R4(x, null, z, null, null)),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id group x by k into g from x in g select new R4(x, g.Key, null, null, null)),
        B(s => from x in s.Q join z in s.Q on x.K equals z.K where x.Id < z.Id select new R4(x, null, z, null, null)),
        B(s => from x in s.Q join z in s.O on x.K equals z.K join d in s.L on z.Id equals d.SaleId into ds select new R4(x, null, z, ds.OrderBy(d => d.Id).FirstOrDefault(), null)),
        B(s => from x in s.Q where s.Y.Any(k => k.Id == x.K) join d in s.L on x.Id equals d.SaleId select new R4(x, null, null, d, null)),
        B(s => s.Q.RightJoin(s.Y, x => x.K, k => k.Id, (x, k) => new R4(x ?? Extra, k, null, null, null))),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id let n = s.L.Count(d => d.ShopId == k.Id) where n > 0 join z in s.O on n equals z.K select new R4(x, k, z, null, null)),
        B(s => from x in s.Q join z in s.O on x.Id equals z.Id join k in s.Y on z.K equals k.Id into ks from k in ks.DefaultIfEmpty() where k == null || k.W != null select new R4(x, k, z, null, null)),
        B(s => s.Q.GroupJoin(s.L, x => x.Id, d => d.SaleId, (x, ds) => new { x, ds }).SelectMany(p => p.ds.DefaultIfEmpty(), (p, d) => new { p.x, d }).Join(s.Y, p => p.x.K, k => k.Id, (p, k) => new R4(p.x, k, null, p.d, null))),
        B(s => from x in s.Q join d in s.L on x.Id equals d.SaleId into ds from d in ds.Where(d => d.Amount > 0.5).DefaultIfEmpty() select new R4(x, null, null, d, null)),
        B(s => from k in s.Y join x in s.Q on k.Id equals x.K into xs from x in xs select new R4(x, k, xs.OrderByDescending(z => z.Id).First(), null, null)),
        // Groups' results joined to tables.
        B(s => from g in s.Q.GroupBy(x => x.K).Select(g => new GSum(g.Key, g.Count(), g.Sum(x => x.D), g.Max(x => x.N))) join x in s.Q on g.K equals (int?)x.K select new R4(x, null, null, null, g)),
        B(s => from t in (from x in s.Q join k in s.Y on x.K equals k.Id group x by k.Id into g select new GSum(g.Key, g.Count(), g.Sum(x => x.D), g.Max(x => x.N))) join k in s.Y on t.K equals (int?)k.Id join x in s.Q on k.Id equals x.K select new R4(x, k, null, null, t)),
        B(s => from k in s.Y join t in s.L.GroupBy(d => d.ShopId).Select(g => new GSum(g.Key, g.Count(), g.Sum(d => d.Amount), g.Max(d => (int?)d.SaleId))) on (int?)k.Id equals t.K join x in s.Q on t.M equals (int?)x.Id select new R4(x, k, null, null, t)),
        B(s => from x in s.Q join t in s.O.GroupBy(z => z.N).Where(g => g.Count() > 1).Select(g => new GSum(g.Key, g.Count(), g.Max(z => z.D), g.Min(z => (int?)z.K))) on x.N equals t.K into ts from t in ts.DefaultIfEmpty() select new R4(x, null, null, null, t)),
        B(s => from t in s.Q.GroupBy(x => x.E).Select(g => new GSum((int)g.Key, g.Count(), g.Sum(x => x.D), g.Sum(x => x.N))) from x in s.Q.Where(x => (int)x.E == t.K).OrderBy(x => x.Id).Take(1) select new R4(x, null, null, null, t)),
        B(s => from x in s.Q join t in s.Q.GroupBy(x => new { x.K, x.B }).Select(g => new GSum(g.Key.K, g.Count(), g.Sum(x => x.D), g.Key.B ? 1 : 0)) on new { x.K, B = x.B ? 1 : 0 } equals new { K = t.K ?? -1, B = t.M ?? -1 } select new R4(x, null, null, null, t)),
        // The rows of a group held in a join's rows, and a value of it that reads the other side.
        B(s => from g in s.Q.GroupBy(x => x.K) join k in s.Y on g.Key equals k.Id from x in g where x.D > g.Count(z => z.Id > k.Id) select new R4(x, k, null, null, new GSum(g.Key, g.Count(z => z.N > k.W), g.Sum(z => z.D), g.Max(z => z.N)))),
        // A grouping that reads the group of a left join.
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id into ks from k in ks.DefaultIfEmpty() group new { x, n = ks.Count() } by x.K into h select new R4(h.OrderBy(e => e.x.Id).First().x, null, null, null, new GSum(h.Key, h.Sum(e => e.n), h.Sum(e => e.x.D), h.Max(e => e.x.N)))),
        // A LeftJoin of groups, read where it is there.
        B(s => s.Y.LeftJoin(s.Q.GroupBy(x => x.K), k => k.Id, g => g.Key, (k, g) => new { k, n = g == null ? 0 : g.Count(), m = g == null ? null : g.Max(z => z.N) }).Join(s.Q, p => p.k.Id, x => x.K, (p, x) => new R4(x, p.k, null, null, new GSum(p.k.Id, p.n, 0, p.m)))),
        // Pairs within a group whose step reads the group.
        B(s => s.Q.GroupBy(x => x.K).SelectMany(g => from a in g from b in g where a.Id < b.Id && (g.Count() > 2 || g.Key == 1) select new R4(a, null, b, null, new GSum(g.Key, g.Count(), g.Sum(z => z.D), g.Max(z => z.N))))),
        // The rows of a left join's groups beside a value of the group.
        B(s => from k in s.Y join x in s.Q on k.Id equals x.K into xs from x in xs.DefaultIfEmpty() where xs.Count() != 1 select new R4(x ?? Extra, k, null, null, new GSum(k.Id, xs.Count(), xs.Sum(z => z.D), xs.Max(z => z.N)))),
        // The groups of another query as a join's inner side.
        B(s => from x in s.Q join g in s.O.GroupBy(z => z.K) on x.K equals g.Key where g.Count() > 1 select new R4(x, null, null, null, new GSum(g.Key, g.Count(), g.Sum(z => z.D), g.Max(z => z.N)))),
        B(s => from k in s.Y join g in s.L.GroupBy(d => d.ShopId) on (int?)k.Id equals g.Key orderby g.Sum(d => d.Amount), k.Id join x in s.Q on k.Id equals x.K select new R4(x, k, null, null, new GSum(g.Key, g.Count(), g.Max(d => d.Amount), g.Min(d => (int?)d.SaleId)))),
        // A group held in a join's rows, read by the steps after it.
        B(s => from g in s.Q.GroupBy(x => x.K) join x in s.Q on g.Key equals x.K where g.Count() > 1 select new R4(x, null, null, null, new GSum(g.Key, g.Count(), g.Sum(z => z.D), g.Max(z => z.N)))),
        B(s => from g in s.Q.GroupBy(x => x.K) join k in s.Y on g.Key equals k.Id orderby g.Sum(z => z.D) descending, k.Id join x in s.Q on k.Id equals x.K select new R4(x, k, null, null, new GSum(g.Key, g.Count(), g.Max(z => z.D), g.Min(z => z.N)))),
        B(s => s.L.GroupBy(d => d.SaleId).Select(g => new { g.Key, G = g }).Join(s.Q, p => p.Key, x => x.Id, (p, x) => new { p, x }).Where(t => t.p.G.Count() > 1 || t.x.B).Select(t => new R4(t.x, null, null, null, new GSum(t.p.Key, t.p.G.Count(), t.p.G.Sum(d => d.Amount), t.p.G.Max(d => d.ShopId))))),
    ];

    internal enum Way { Inner, GroupLeft, LeftJoin, Correlated, Theta, Lateral, Semi, Anti }

    /// <summary>The stages that join a table into one place of the row on one key, in every way the key allows.</summary>
    private static IEnumerable<Stage> Ways<T, K>((string Name, Func<Src, IQueryable<T>> Of)[] tables, Expression<Func<R4, K>> outer, Expression<Func<T, K>> inner,
        Expression<Func<R4, T, R4>> make, Expression<Func<T, int>> order, Expression<Func<R4, T, bool>> theta, bool equatable,
        [CallerArgumentExpression(nameof(outer))] string outerName = "", [CallerArgumentExpression(nameof(inner))] string innerName = "", [CallerArgumentExpression(nameof(make))] string makeName = "")
    {
        foreach (var (index, (table, of)) in tables.Index())
            foreach (var way in Enum.GetValues<Way>())
            {
                // `==` of objects compares references: only keys of values are written as a condition.
                if (!equatable && way is not (Way.Inner or Way.GroupLeft or Way.LeftJoin)) continue;
                yield return new($"{way} {table} on {outerName} == {innerName} -> {makeName}", (j, s) => Join(way, j, of(s), outer, inner, make, order, theta, captured: false));
                // A query of the table read inside a lambda: embedded as a value (F#, expression builders) above, read from a
                // closure as C# captures it here.
                if (index > 0 && way is not (Way.Inner or Way.GroupLeft or Way.LeftJoin))
                    yield return new($"{way} {table} (captured) on {outerName} == {innerName} -> {makeName}", (j, s) => Join(way, j, of(s), outer, inner, make, order, theta, captured: true));
            }
    }

    /// <summary>The rows joined with a table in one way: the stages of this fuzzer and of <see cref="Stars"/>.</summary>
    internal static IQueryable<TR> Join<TR, T, K>(Way way, IQueryable<TR> rows, IQueryable<T> table, Expression<Func<TR, K>> outer, Expression<Func<T, K>> inner,
        Expression<Func<TR, T, TR>> make, Expression<Func<T, int>> order, Expression<Func<TR, T, bool>> theta, bool captured)
    {
        var r = outer.Parameters[0];
        var t = inner.Parameters[0];
        Expression source = captured ? Expression.Field(Expression.Constant(new Captured<T>(table)), nameof(Captured<T>.Table)) : Expression.Constant(table);
        // The rows of the table that match row r: t => inner(t) == outer(r), and the condition beside it.
        Expression matches = Expression.Equal(inner.Body, outer.Body);
        if (way == Way.Theta) matches = Expression.AndAlso(matches, Replaced(theta.Body, (theta.Parameters[0], r), (theta.Parameters[1], t)));
        Expression where = Expression.Call(typeof(Queryable), nameof(Queryable.Where), [typeof(T)], source, Expression.Quote(Expression.Lambda<Func<T, bool>>(matches, t)));
        switch (way)
        {
            case Way.Inner: return rows.Join(table, outer, inner, make);
            case Way.LeftJoin: return rows.LeftJoin(table, outer, inner, make);
            case Way.GroupLeft:
                var pairs = rows.GroupJoin(table, outer, inner, (row, ts) => new { row, ts });
                return pairs.SelectMany(p => p.ts.DefaultIfEmpty(), Inlined(pairs, p => p.row, make));
            case Way.Correlated or Way.Theta:
                return rows.SelectMany(Expression.Lambda<Func<TR, IEnumerable<T>>>(where, r), make);
            case Way.Lateral:
                var first = Expression.Call(typeof(Queryable), nameof(Queryable.Take), [typeof(T)],
                    Expression.Call(typeof(Queryable), nameof(Queryable.OrderBy), [typeof(T), typeof(int)], where, Expression.Quote(order)), Expression.Constant(1));
                return rows.SelectMany(Expression.Lambda<Func<TR, IEnumerable<T>>>(first, r), make);
            default:
                Expression any = Expression.Call(typeof(Queryable), nameof(Queryable.Any), [typeof(T)], source, Expression.Quote(Expression.Lambda<Func<T, bool>>(matches, t)));
                return rows.Where(Expression.Lambda<Func<TR, bool>>(way == Way.Semi ? any : Expression.Not(any), r));
        }
    }

    /// <summary><c>(x, t) =&gt; make(row(x), t)</c>: the result made of the row a pair holds.</summary>
    private static Expression<Func<X, T, TR>> Inlined<X, TR, T>(IQueryable<X> pairs, Expression<Func<X, TR>> row, Expression<Func<TR, T, TR>> make) =>
        Expression.Lambda<Func<X, T, TR>>(Replaced(make.Body, (make.Parameters[0], row.Body)), row.Parameters[0], make.Parameters[1]);

    private static Expression Replaced(Expression body, params (ParameterExpression From, Expression To)[] map) => new Replacer(map).Visit(body);

    private sealed class Captured<T>(IQueryable<T> table) { public IQueryable<T> Table = table; }

    private sealed class Replacer((ParameterExpression From, Expression To)[] map) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => map.FirstOrDefault(m => m.From == node).To ?? node;
    }

    /// <summary>The tables joined in: a table, or a query of it (rows chosen, a union, one row of each group, the first rows).</summary>
    private static readonly (string Name, Func<Src, IQueryable<Shop>> Of)[] Shops =
    [
        ("y", s => s.Y), ("y.Where(k => k.W != null)", s => s.Y.Where(k => k.W != null)), ("y.Concat(y.Where(k => k.Id > 1))", s => s.Y.Concat(s.Y.Where(k => k.Id > 1))),
        ("y.DistinctBy(k => k.Name)", s => s.Y.DistinctBy(k => k.Name)), ("y.OrderByDescending(k => k.Id).Take(2)", s => s.Y.OrderByDescending(k => k.Id).Take(2)),
    ];

    private static readonly (string Name, Func<Src, IQueryable<Sale>> Of)[] Sales =
    [
        ("o", s => s.O), ("q", s => s.Q), ("o.Where(z => z.B)", s => s.O.Where(z => z.B)), ("o.Concat(q)", s => s.O.Concat(s.Q)), ("o.DistinctBy(z => z.K)", s => s.O.DistinctBy(z => z.K)),
        ("o.GroupBy(z => z.N).Select(g => g.OrderByDescending(z => z.Id).First())", s => s.O.GroupBy(z => z.N).Select(g => g.OrderByDescending(z => z.Id).First())),
        ("o.OrderByDescending(z => z.D).ThenBy(z => z.Id).Take(3)", s => s.O.OrderByDescending(z => z.D).ThenBy(z => z.Id).Take(3)),
    ];

    private static readonly (string Name, Func<Src, IQueryable<Line>> Of)[] Lines =
    [
        ("l", s => s.L), ("l.Where(d => d.Note != null)", s => s.L.Where(d => d.Note != null)), ("l.Select(d => new Line(d.Id, d.SaleId, d.ShopId, d.Amount * 2, d.Note))", s => s.L.Select(d => new Line(d.Id, d.SaleId, d.ShopId, d.Amount * 2, d.Note))),
        ("l.OrderBy(d => d.Amount).ThenBy(d => d.Id).Skip(1)", s => s.L.OrderBy(d => d.Amount).ThenBy(d => d.Id).Skip(1)),
    ];

    /// <summary>The results of groupings: on keys of every kind (a nullable key with a null group, a composite, an enum, a date, a
    /// string), with a condition on the groups, the first groups, distinct results, groups of joined rows.</summary>
    private static readonly (string Name, Func<Src, IQueryable<GSum>> Of)[] Groups =
    [
        ("q.GroupBy(x => x.K)", s => s.Q.GroupBy(x => x.K).Select(g => new GSum(g.Key, g.Count(), g.Sum(x => x.D), g.Max(x => x.N)))),
        ("q.GroupBy(x => x.N)", s => s.Q.GroupBy(x => x.N).Select(g => new GSum(g.Key, g.Count(), g.Sum(x => x.D), g.Min(x => (int?)x.K)))),
        ("o.GroupBy(z => new { z.K, z.B }).Where(g => g.Count() > 1)", s => s.O.GroupBy(z => new { z.K, z.B }).Where(g => g.Count() > 1).Select(g => new GSum(g.Key.K, g.Count(), g.Max(z => z.D), g.Key.B ? 1 : 0))),
        ("o.GroupBy(z => z.E)", s => s.O.GroupBy(z => z.E).Select(g => new GSum((int)g.Key, g.Count(), g.Average(z => z.D), g.Sum(z => z.N)))),
        ("q.GroupBy(x => x.Day).OrderByDescending(t => t.N).ThenBy(t => t.K).Take(2)", s => s.Q.GroupBy(x => x.Day).Select(g => new GSum(g.Key.Day, g.Count(), g.Sum(x => x.D), g.Max(x => x.N))).OrderByDescending(t => t.N).ThenBy(t => t.K).Take(2)),
        ("q.GroupBy(x => x.S).Distinct()", s => s.Q.GroupBy(x => x.S).Select(g => new GSum(g.Key.Length, g.Count(), 0, (int?)null)).Distinct()),
        ("l.GroupBy(d => d.ShopId)", s => s.L.GroupBy(d => d.ShopId).Select(g => new GSum(g.Key, g.Count(), g.Sum(d => d.Amount), g.Max(d => (int?)d.SaleId)))),
        ("q join y group by k.Id", s => from x in s.Q join k in s.Y on x.K equals k.Id group x by k.Id into g select new GSum(g.Key, g.Count(), g.Sum(x => x.D), g.Max(x => x.N))),
    ];

    private static readonly Stage[] Attach =
    [
        // B, a shop.
        .. Ways(Shops, r => r.A.K, k => k.Id, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => k.Name != r.A.S, true),
        .. Ways(Shops, r => r.A.N, k => k.W, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => k.Id >= r.A.K, true),
        .. Ways(Shops, r => r.C == null ? (int?)null : r.C.K, k => (int?)k.Id, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => k.W != r.A.N, true),
        .. Ways(Shops, r => r.D == null ? null : r.D.ShopId, k => (int?)k.Id, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => r.D!.Amount < k.Id + 1, true),
        .. Ways(Shops, r => new { K = r.A.K, B = r.A.B }, k => new { K = k.Id, B = k.W != null }, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => true, false),
        .. Ways(Shops, r => r.A.T, k => k.Name, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => k.W != null, true),
        // Keys of decimals of two scales (1.5 == 1.50): from a nullable earlier slot, and as a member of a composite key.
        .. Ways(Shops, r => r.C == null ? (decimal?)null : r.C.K * 0.1m, k => (decimal?)k.Id * 0.100m, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => k.Id <= r.A.K, true),
        .. Ways(Shops, r => new { K = r.A.K * 0.5m, B = r.A.B }, k => new { K = k.Id * 0.50m, B = k.W != null }, (r, k) => new R4(r.A, k, r.C, r.D, r.G), k => k.Id, (r, k) => true, false),
        // C, another sale.
        .. Ways(Sales, r => r.A.D, z => z.D, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.Id > r.A.Id, true),
        .. Ways(Sales, r => r.A.E, z => z.E, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.K != r.A.K, true),
        .. Ways(Sales, r => r.A.Day, z => z.Day, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => true, true),
        .. Ways(Sales, r => r.A.S, z => z.S, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.T == r.A.T, true),
        .. Ways(Sales, r => r.A.K, z => z.K, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.Id != r.A.Id, true),
        .. Ways(Sales, r => r.A.N, z => z.N, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.D > r.A.D, true),
        .. Ways(Sales, r => r.B == null ? (int?)null : r.B.Id, z => (int?)z.K, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.T != r.B!.Name, true),
        .. Ways(Sales, r => r.D == null ? (int?)null : r.D.SaleId, z => (int?)z.Id, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.E != r.A.E, true),
        .. Ways(Sales, r => new { r.A.K, r.A.E }, z => new { z.K, z.E }, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => true, false),
        .. Ways(Sales, r => r.A.K * 0.5m, z => z.K * 0.500m, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.Id != r.A.Id, true),
        .. Ways(Sales, r => (decimal?)r.A.N * 0.25m, z => (decimal?)z.N * 0.2500m, (r, z) => new R4(r.A, r.B, z, r.D, r.G), z => z.Id, (r, z) => z.D > r.A.D, true),
        // D, a line.
        .. Ways(Lines, r => r.A.D, d => d.Amount, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => d.SaleId != r.A.Id, true),
        .. Ways(Lines, r => r.A.T, d => d.Note, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => d.ShopId != null, true),
        .. Ways(Lines, r => r.A.Id, d => d.SaleId, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => d.Amount >= r.A.D, true),
        .. Ways(Lines, r => r.A.Id * 1.0m, d => d.SaleId * 1.00m, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => d.Amount >= r.A.D, true),
        .. Ways(Lines, r => r.C == null ? (int?)null : r.C.Id, d => (int?)d.SaleId, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => d.Note != r.A.T, true),
        .. Ways(Lines, r => r.B == null ? (int?)null : r.B.Id, d => d.ShopId, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => d.SaleId != r.A.Id, true),
        .. Ways(Lines, r => new { S = r.A.Id, H = r.B == null ? -1 : r.B.Id }, d => new { S = d.SaleId, H = d.ShopId ?? -1 }, (r, d) => new R4(r.A, r.B, r.C, d, r.G), d => d.Id, (r, d) => true, false),
        // G, a group's results.
        .. Ways(Groups, r => (int?)r.A.K, g => g.K, (r, g) => new R4(r.A, r.B, r.C, r.D, g), g => g.N, (r, g) => g.N > 1, true),
        .. Ways(Groups, r => r.A.N, g => g.M, (r, g) => new R4(r.A, r.B, r.C, r.D, g), g => g.N, (r, g) => g.D != r.A.D, true),
        .. Ways(Groups, r => r.C == null ? (int?)null : r.C.K, g => g.K, (r, g) => new R4(r.A, r.B, r.C, r.D, g), g => g.N, (r, g) => g.K != r.A.K, true),
        .. Ways(Groups, r => r.A.K, g => g.N, (r, g) => new R4(r.A, r.B, r.C, r.D, g), g => g.N, (r, g) => g.M != r.A.N, true),
        .. Ways(Groups, r => new { K = r.A.K, B = 1 }, g => new { K = g.K ?? -1, B = g.N > 1 ? 1 : 0 }, (r, g) => new R4(r.A, r.B, r.C, r.D, g), g => g.N, (r, g) => true, false),
    ];

    /// <summary>Steps over the joined rows.</summary>
    private static readonly Stage[] Over =
    [
        P((j, s) => j.Where(r => r.B != null)), P((j, s) => j.Where(r => r.C == null)), P((j, s) => j.Where(r => r.D != null && r.D.Amount > 1)),
        P((j, s) => j.Where(r => (r.B == null ? "-" : r.B.Name) != "two")), P((j, s) => j.Where(r => r.C == null || r.C.D >= r.A.D)), P((j, s) => j.Where(r => r.A.K == (r.B == null ? -1 : r.B.Id))),
        P((j, s) => j.Where(r => s.L.Any(d => d.SaleId == r.A.Id && d.ShopId == (r.B == null ? (int?)null : r.B.Id)))), P((j, s) => j.Where(r => s.O.Count(z => z.K == r.A.K) > (r.C == null ? 0 : 1))),
        P((j, s) => j.OrderBy(r => r.B == null ? -1 : r.B.Id).ThenBy(r => r.A.Id).ThenBy(r => r.C == null ? -1 : r.C.Id).ThenBy(r => r.D == null ? -1 : r.D.Id)), P((j, s) => j.OrderByDescending(r => r.A.Id)),
        P((j, s) => j.OrderBy(r => r.D == null ? (double?)null : r.D.Amount)), P((j, s) => j.Distinct()), P((j, s) => j.DistinctBy(r => r.B)), P((j, s) => j.DistinctBy(r => new { r.A.K, C = r.C == null })),
        P((j, s) => j.Take(4)), P((j, s) => j.Skip(1)), P((j, s) => j.Where((r, i) => i % 2 == 0)), P((j, s) => j.Select(r => new R4(r.A, null, r.C, r.D, r.G))), P((j, s) => j.Select(r => new R4(r.C ?? r.A, r.B, r.A, r.D, r.G))),
        P((j, s) => j.GroupBy(r => r.B).SelectMany(g => g.Take(2))), P((j, s) => j.Concat(j)), P((j, s) => j.Where(r => r.D == null || r.B == null || r.D.ShopId == r.B.Id)),
        P((j, s) => from r in j join k in s.Y on r.A.K equals k.Id select new R4(r.A, k, r.C, r.D, r.G)), P((j, s) => from r in j let c = r.C ?? r.A where c.K > 0 select new R4(r.A, r.B, c, r.D, r.G)),
        P((j, s) => j.Join(j, a => a.A.Id, b => b.A.Id, (a, b) => new R4(a.A, b.B, a.C, b.D, a.G))), P((j, s) => from a in j join b in j on a.B equals b.B select new R4(a.A, a.B, b.A, a.D, a.G)),
        P((j, s) => j.GroupBy(r => r.A.K).Select(g => new R4(g.OrderBy(r => r.A.Id).First().A, null, g.OrderByDescending(r => r.A.Id).First().A, null, null))),
        P((j, s) => j.GroupBy(r => r.B).Select(g => new R4(g.OrderBy(r => r.A.Id).Last().A, g.Key, null, null, null))),
        P((j, s) => j.RightJoin(s.Y, r => r.A.K, k => k.Id, (r, k) => new R4(r == null ? Extra : r.A, k, r == null ? null : r.C, r == null ? null : r.D, r == null ? null : r.G))),
        P((j, s) => from r in j join d in s.L on r.A.Id equals d.SaleId into ds select new R4(r.A, r.B, r.C, ds.OrderByDescending(d => d.Amount).ThenBy(d => d.Id).FirstOrDefault(), r.G)),
        P((j, s) => j.Where(r => r.C != null && r.B != null && r.C.K == r.B.Id)), P((j, s) => j.SelectMany(r => s.Y.Where(k => k.Id == r.A.K || k.W == r.A.N), (r, k) => new R4(r.A, k, r.C, r.D, r.G))),
        P((j, s) => j.OrderBy(r => r.C == null ? "" : r.C.S).ThenBy(r => r.A.Id).Skip(1).Take(5)), P((j, s) => j.Select(r => new R4(r.A, r.B, r.D == null ? null : r.A, r.D, r.G))),
        // Groups of the joined rows joined back to them, and steps reading a group's results.
        P((j, s) => from r in j join t in j.GroupBy(r => r.B == null ? -1 : r.B.Id).Select(g => new GSum(g.Key, g.Count(), g.Sum(r => r.A.D), g.Max(r => r.A.N))) on (int?)(r.B == null ? -1 : r.B.Id) equals t.K select new R4(r.A, r.B, r.C, r.D, t)),
        P((j, s) => j.Where(r => r.G == null || r.G.N > 1)), P((j, s) => j.Select(r => new R4(r.A, r.B, r.C, r.D, null))),
        P((j, s) => j.Where(r => s.Q.GroupBy(x => x.K).Where(g => g.Key == r.A.K).Select(g => g.Count()).FirstOrDefault() > 1)),
        P((j, s) => from r in j join t in s.L.GroupBy(d => d.SaleId).Select(g => new GSum(g.Key, g.Count(), g.Max(d => d.Amount), g.Count(d => d.Note != null))) on (int?)r.A.Id equals t.K into ts from t in ts.DefaultIfEmpty() select new R4(r.A, r.B, r.C, r.D, t)),
        // Set operations of joined rows: whole rows compared by value, entities missing or present, NaN amounts.
        P((j, s) => j.Union(j.Where(r => r.B == null))), P((j, s) => j.Where(r => r.B != null).Union(j.Where(r => r.C == null))), P((j, s) => j.Except(j.Where(r => r.D != null))),
        P((j, s) => j.Intersect(j.Where(r => r.A.K > 1))), P((j, s) => j.Union(j.Select(r => new R4(r.A, null, r.C, r.D, r.G)))), P((j, s) => j.Except(j.Take(2))), P((j, s) => j.Intersect(j.Skip(1))),
        P((j, s) => j.UnionBy(j.Where(r => r.C != null), r => r.B)), P((j, s) => j.ExceptBy(s.Y.Where(k => k.W != null).Select(k => (Shop?)k), r => r.B)), P((j, s) => j.ExceptBy(s.Y.Where(k => k.W != null), r => r.B)), P((j, s) => j.IntersectBy(s.Y.Where(k => k.W != null), r => r.B)), P((j, s) => j.IntersectBy(s.O.Select(z => z.K), r => r.A.K)),
        P((j, s) => j.ExceptBy(s.L.Select(d => (int?)d.SaleId), r => r.C == null ? (int?)null : r.C.Id)),
        P((j, s) => j.UnionBy(j.Select(r => new R4(r.C ?? r.A, r.B, r.A, r.D, r.G)), r => new { r.A.Id, B = r.B == null ? -1 : r.B.Id })),
        P((j, s) => j.Union(from x in s.Q join k in s.Y on x.K equals k.Id select new R4(x, k, null, null, null))), P((j, s) => j.Except(from x in s.Q join d in s.L on x.Id equals d.SaleId select new R4(x, null, null, d, null))),
        P((j, s) => j.Union(s.Q.LeftJoin(s.Y, x => x.K, k => k.Id, (x, k) => new R4(x, k, null, null, null)))), P((j, s) => j.Intersect(from x in s.Q from d in s.L.Where(d => d.SaleId == x.Id).DefaultIfEmpty() select new R4(x, null, null, d, null))),
        P((j, s) => j.Concat(j.Where(r => r.D == null)).Distinct()), P((j, s) => j.Except(j.Where(r => r.G != null && r.G.N > 1)).OrderBy(r => r.A.Id)),
        // Zips: joined rows paired by position with themselves (shifted, reordered, filtered), tables, a group's results and
        // other joins; the tuple and three-sequence forms; joined rows as the second sequence.
        P((j, s) => j.Zip(j.Skip(1), (a, b) => new R4(a.A, b.B, a.C, b.D, a.G))), P((j, s) => j.Zip(j.OrderByDescending(r => r.A.Id).ThenBy(r => r.B == null ? -1 : r.B.Id), (a, b) => new R4(a.A, a.B, b.A, b.D, b.G))),
        P((j, s) => j.Zip(j.Where(r => r.B != null), (a, b) => new R4(b.A, a.B, a.A, a.D, b.G))), P((j, s) => j.Zip(s.Q, (r, x) => new R4(r.A, r.B, x, r.D, r.G))),
        P((j, s) => s.O.Zip(j, (z, r) => new R4(z, r.B, r.A, r.D, r.G))), P((j, s) => j.Zip(s.L.OrderBy(d => d.Amount).ThenBy(d => d.Id), (r, d) => new R4(r.A, r.B, r.C, d, r.G))),
        P((j, s) => j.Zip(s.Y).Select(t => new R4(t.First.A, t.Second, t.First.C, t.First.D, t.First.G))), P((j, s) => j.Zip(s.Q, s.Y).Select(t => new R4(t.First.A, t.Third, t.Second, t.First.D, t.First.G))),
        P((j, s) => j.Zip(s.Q.GroupBy(x => x.K).OrderBy(g => g.Key).Select(g => new GSum(g.Key, g.Count(), g.Sum(x => x.D), g.Max(x => x.N))), (r, g) => new R4(r.A, r.B, r.C, r.D, g))),
        P((j, s) => j.Zip(from x in s.Q join d in s.L on x.Id equals d.SaleId select new { x, d }, (r, p) => new R4(r.A, r.B, p.x, p.d, r.G))),
        P((j, s) => j.Zip(s.Q.LeftJoin(s.Y, x => x.K, k => k.Id, (x, k) => new { x, k }), (r, p) => new R4(p.x, p.k, r.A, r.D, r.G))),
        P((j, s) => (from x in s.Q join k in s.Y on x.K equals k.Id select new R4(x, k, null, null, null)).Zip(j, (a, b) => new R4(a.A, a.B, b.A, b.D, b.G))),
        P((j, s) => j.Zip(j.Select(r => r.D), (r, d) => new R4(r.A, r.B, r.C, d, r.G)).Where(r => r.D != null)), P((j, s) => j.Take(3).Zip(j.Reverse(), (a, b) => new R4(a.A, b.B, b.A, a.D, a.G))),
    ];

    private static readonly End[] Ends =
    [
        E((j, s) => j), E((j, s) => j.Count()), E((j, s) => j.Any(r => r.D == null)), E((j, s) => j.Max(r => r.A.Id)), E((j, s) => j.FirstOrDefault(r => r.C != null)),
        E((j, s) => j.Select(r => new { r.A.Id, B = r.B == null ? null : r.B.Name, C = r.C == null ? (int?)null : r.C.Id, D = r.D == null ? (double?)null : r.D.Amount })),
        E((j, s) => j.GroupBy(r => r.B == null ? -1 : r.B.Id).Select(g => new { g.Key, N = g.Count(), S = g.Sum(r => r.D == null ? 0 : r.D.Amount), C = g.Count(r => r.C != null) })),
        // Decimals of two scales: a key, a union and a lookup of the joined rows' values.
        E((j, s) => j.GroupBy(r => r.C == null ? r.A.K * 0.5m : r.C.K * 0.250m).Select(g => new { g.Key, N = g.Count() })),
        E((j, s) => j.Select(r => r.A.K * 0.5m).Union(j.Select(r => r.D == null ? 0.25m : (decimal)r.D.SaleId * 0.125m))),
        E((j, s) => j.Select(r => new { r.A.Id, M = r.A.K * 0.5m }).Except(s.Q.Select(x => new { x.Id, M = x.K * 0.50m }))),
        E((j, s) => j.Where(r => s.O.Any(z => z.K * 0.500m == r.A.K * 0.5m && z.Id != r.A.Id)).Select(r => r.A.Id)),
        E((j, s) => j.GroupBy(r => r.B).Select(g => new { g.Key, Ids = g.Select(r => r.A.Id).ToList() })), E((j, s) => j.GroupBy(r => new { r.A.K, HasC = r.C != null }).Select(g => new { g.Key, M = g.Max(r => r.A.D) })),
        E((j, s) => j.Select(r => r.B).Distinct()), E((j, s) => j.Select(r => r.C).Where(c => c != null)), E((j, s) => j.Sum(r => r.D == null ? 0 : r.D.Amount)),
        E((j, s) => j.CountBy(r => r.B == null ? "-" : r.B.Name)), E((j, s) => j.Select((r, i) => new { i, r.A.Id, D = r.D == null ? -1 : r.D.Id })),
        E((j, s) => j.Select(r => new { r.A.Id, N = s.L.Count(d => d.SaleId == r.A.Id), M = s.L.Where(d => d.ShopId == (r.B == null ? (int?)null : r.B.Id)).Max(d => (double?)d.Amount) })),
        E((j, s) => j.GroupBy(r => r.A.Id).Select(g => new { g.Key, Shops = g.Select(r => r.B).Distinct().Count(), Lines = g.Where(r => r.D != null).Select(r => r.D!.Id).OrderBy(i => i).ToList() })),
        E((j, s) => from r in j join k in s.Y on r.A.N equals k.W into ks select new { r.A.Id, N = ks.Count(), F = ks.Select(k => k.Name).FirstOrDefault() }),
        E((j, s) => j.Select(r => new { r.A.Id, r.B, r.D })), E((j, s) => j.Where(r => r.B != null).Select(r => r.B!).GroupBy(k => k.Name).Select(g => new { g.Key, N = g.Count() })),
        E((j, s) => j.Select(r => r.D == null ? r.A.D : r.D.Amount).DefaultIfEmpty(-1).Max()), E((j, s) => j.OrderBy(r => r.A.Id).ThenBy(r => r.B == null ? -1 : r.B.Id).Select(r => r.A.Id).Distinct()),
        // Groups again after joins with groups' results.
        E((j, s) => j.Where(r => r.G != null).GroupBy(r => r.G.N).Select(g => new { g.Key, C = g.Count(), S = g.Sum(r => r.G.D) })), E((j, s) => j.Sum(r => r.G == null ? 0 : r.G.N)),
        E((j, s) => j.GroupBy(r => r.G).Select(g => new { g.Key, N = g.Count() })), E((j, s) => j.Select(r => new { r.A.Id, G = r.G == null ? (int?)null : r.G.K, M = r.G == null ? null : r.G.M })),
        E((j, s) => from r in j group r by r.A.K into g join t in s.Q.GroupBy(x => x.K).Select(h => new { h.Key, N = h.Count() }) on g.Key equals t.Key select new { g.Key, N = g.Count(), T = t.N }),
        // Set operations of what the joined rows hold.
        E((j, s) => j.Select(r => r.B).Union(s.Y)), E((j, s) => j.Select(r => r.C).Except(s.O)), E((j, s) => j.Select(r => r.D).Union(s.L.Select(d => (Line?)d)).Count()),
        E((j, s) => j.Select(r => new { r.A.Id, B = r.B == null ? null : r.B.Name }).Intersect(j.Select(r => new { r.A.Id, B = (string?)"one" }))),
        E((j, s) => j.Union(j.Where(r => r.B != null)).Count()), E((j, s) => j.Select(r => r.A.Id).Except(j.Where(r => r.D != null).Select(r => r.A.Id))),
        E((j, s) => j.Select(r => r.D == null ? (double?)null : r.D.Amount).Union(s.L.Select(d => (double?)d.Amount))), E((j, s) => j.Select(r => r.G).Intersect(j.Select(r => r.G))),
        E((j, s) => j.Select(r => new { r.A, r.B }).Except(s.Q.Select(x => new { A = x, B = (Shop?)null }))),
        // Zips of what the joined rows hold.
        E((j, s) => j.Zip(s.L, (r, d) => r.A.Id * 100 + d.Id)), E((j, s) => j.Select(r => r.A.Id).Zip(j.Select(r => r.B)).Count(t => t.Second != null)),
        E((j, s) => j.Zip(j.Skip(1)).Select(t => new { A = t.First.A.Id, B = t.Second.A.Id, Same = t.First.B == t.Second.B })),
        E((j, s) => j.Zip(s.Y, (r, k) => new { r.A.Id, k.Name, D = r.D == null ? -1.0 : r.D.Amount }).GroupBy(p => p.Name).Select(g => new { g.Key, N = g.Count(), S = g.Sum(p => p.D) })),
        E((j, s) => j.Select(r => r.C).Zip(j.Select(r => r.G), j.Select(r => r.A.D))), E((j, s) => j.Zip(s.Q, (r, x) => r.A.K == x.K).Count(b => b)),
    ];

    private static Data Make(Random r)
    {
        T Pick<T>(T[] values) => values[r.Next(values.Length)];
        Sale Row(int id) => new(id, r.Next(0, 5), Pick<int?>([null, 0, 1, 2, 3]), Pick([-2.5, 0.0, 0.5, 1.5, double.NaN]), Pick<double?>([null, 0.5, 1.0]), Pick(["", "a", "ab", "b"]), Pick<string?>([null, "a", "b", "two", "one"]), Pick([Level.Low, Level.Mid, Level.High]), r.Next(2) == 0, new(2024, 1, r.Next(1, 29)));
        Sale[] rows = [.. Enumerable.Range(0, Pick([0, 1, 4, 7])).Select(Row)];
        Sale[] others = [.. rows.Where(_ => r.Next(3) == 0), .. Enumerable.Range(20, r.Next(0, 6)).Select(Row)];
        Shop[] shops = [.. Enumerable.Range(0, r.Next(0, 5)).Select(i => new Shop(i, Pick(["one", "two", "three"]), Pick<int?>([null, 1, 2, 3])))];
        int[] saleIds = [.. rows.Select(x => x.Id), .. others.Select(x => x.Id), 97];
        Line[] lines = [.. Enumerable.Range(0, Pick([0, 3, 8])).Select(i => new Line(i, Pick(saleIds), Pick<int?>([null, 0, 1, 2, 3]), Pick([0.0, 0.5, 1.5, 2.0, double.NaN]), Pick<string?>([null, "a", "b", "one"])))];
        return new(rows, others, shops, lines);
    }

    private enum Kind { Same, Refused, Throws, Order, Differs, RefThrows }

    private static (Kind Kind, string Want, string Got) Run(Data data, Start start, IReadOnlyList<Stage> stages, End end, HashSet<string>? fired = null)
    {
        object? Over(Src s) => end.Run(stages.Aggregate(start.Run(s), (rows, stage) => stage.Run(rows, s)), s);
        string want;
        try { want = Steps.Text(Over(new(data.Rows.AsQueryable(), data.Others.AsQueryable(), data.Shops.AsQueryable(), data.Lines.AsQueryable()))); }
        catch (Exception e) { return (Kind.RefThrows, Steps.Cause(e).GetType().Name, ""); }
        using DataFrame rows = DataFrame.From<Sale>(data.Rows), others = DataFrame.From<Sale>(data.Others), shops = DataFrame.From<Shop>(data.Shops), lines = DataFrame.From<Line>(data.Lines);
        if (fired is not null) OptimizerProbe.observer = name => fired.Add(name);
        try
        {
            string got = Steps.Text(Over(new(rows.AsQueryable<Sale>(), others.AsQueryable<Sale>(), shops.AsQueryable<Shop>(), lines.AsQueryable<Line>())));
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

    /// <summary>The smallest of the stages and rows with the same kind of outcome.</summary>
    private static (Data, List<Stage>) Shrink(Data data, Start start, List<Stage> stages, End end, Kind kind)
    {
        bool Holds(Data d, List<Stage> s) => Run(d, start, s, end).Kind == kind;
        for (int i = stages.Count - 1; i >= 0; i--)
            if ((List<Stage>)[.. stages.Where((_, k) => k != i)] is var fewer && Holds(data, fewer)) stages = fewer;
        for (int pass = 0; pass < 2; pass++)
        {
            for (int i = data.Rows.Length - 1; i >= 0; i--)
                if (data with { Rows = Without(data.Rows, i) } is var fewer && Holds(fewer, stages)) data = fewer;
            for (int i = data.Others.Length - 1; i >= 0; i--)
                if (data with { Others = Without(data.Others, i) } is var fewer && Holds(fewer, stages)) data = fewer;
            for (int i = data.Shops.Length - 1; i >= 0; i--)
                if (data with { Shops = Without(data.Shops, i) } is var fewer && Holds(fewer, stages)) data = fewer;
            for (int i = data.Lines.Length - 1; i >= 0; i--)
                if (data with { Lines = Without(data.Lines, i) } is var fewer && Holds(fewer, stages)) data = fewer;
        }
        return (data, stages);

        static T[] Without<T>(T[] rows, int i) => [.. rows[..i], .. rows[(i + 1)..]];
    }

    /// <summary>The plans of a random case's rows before its end (IR before and after the optimizer): <c>joins-plan &lt;seed&gt; &lt;case&gt;</c>.</summary>
    public static void Plan(long seed, int index)
    {
        Random r = new(unchecked((int)(seed * 1_000_003 + index)));
        var data = Make(r);
        var (start, stages, end) = Chosen(r);
        using DataFrame rows = DataFrame.From<Sale>(data.Rows), others = DataFrame.From<Sale>(data.Others), shops = DataFrame.From<Shop>(data.Shops), lines = DataFrame.From<Line>(data.Lines);
        Src s = new(rows.AsQueryable<Sale>(), others.AsQueryable<Sale>(), shops.AsQueryable<Shop>(), lines.AsQueryable<Line>());
        Console.WriteLine($"{start.Name}{string.Concat(stages.Select(x => $"\n  -> {x.Name}"))}\n  => {end.Name}");
        var query = (Kaminari.Samidare.IQueryExplainable)stages.Aggregate(start.Run(s), (j, stage) => stage.Run(j, s));
        Console.WriteLine($"IR before:\n{query.ExplainLogicalPlan()}");
        var inspection = query.InspectPlan(true);
        Console.WriteLine($"IR optimized:\n{inspection.LogicalPlan?.Value}\n{inspection.NativePlan}");
    }

    public static void Run(long seed, int count, bool showRefused, bool each = false)
    {
        Dictionary<Kind, int> kinds = [];
        Dictionary<string, int> rules = [];
        Dictionary<string, (int Count, string Report)> findings = [];
        Dictionary<string, (int Count, string Report)> refusals = [];
        // Every start, stage and end alone.
        (Start, List<Stage>, End)[] alone = each
            ? [.. Starts.Select(start => (start, new List<Stage>(), Ends[0])), .. Attach.Concat(Over).Select(stage => (Starts[0], new List<Stage> { stage }, Ends[0])),
                .. Ends.Select(end => (Starts[3], new List<Stage>(), end))]
            : [];
        for (int i = 0; i < (each ? count * alone.Length : count); i++)
        {
            Random r = new(unchecked((int)(seed * 1_000_003 + i)));
            var data = Make(r);
            var (start, stages, end) = each ? alone[i % alone.Length] : Chosen(r);
            HashSet<string> fired = [];
            var (kind, _, _) = Run(data, start, stages, end, fired);
            kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
            if (kind != Kind.RefThrows)
                foreach (var rule in fired) rules[rule] = rules.GetValueOrDefault(rule) + 1;
            if (kind is Kind.Same or Kind.RefThrows || kind == Kind.Refused && !showRefused) continue;
            (data, stages) = Shrink(data, start, stages, end, kind);
            var (_, want, got) = Run(data, start, stages, end);
            string shape = $"{start.Name}{string.Concat(stages.Select(s => $"\n     -> {s.Name}"))}\n  => {end.Name}";
            var into = kind == Kind.Refused ? refusals : findings;
            string key = kind + shape;
            into[key] = into.TryGetValue(key, out var known)
                ? known with { Count = known.Count + 1 }
                : (1, $"{kind} (seed {seed}, case {i})\n     {shape}\n  q {Steps.List(data.Rows)}\n  o {Steps.List(data.Others)}\n  y {Steps.List(data.Shops)}\n  l {Steps.List(data.Lines)}\n  want {Cut(want)}\n  got  {Cut(got)}");
        }
        Console.WriteLine($"JOINS seed={seed} count={count} {string.Join(" ", kinds.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"))}; {findings.Count} findings, {refusals.Count} refused shapes");
        Console.WriteLine($"rules (shapes changed): {string.Join(" ", Stars.Watched.Select(w => $"{w}={rules.GetValueOrDefault(w)}"))}");
        foreach (var (n, report) in findings.Values.Concat(refusals.Values).OrderByDescending(f => f.Count)) Console.WriteLine($"\n--- x{n} {report}");

        static string Cut(string text) => text.Length > 900 ? text[..900] + ".." : text;
    }

    private static (Start, List<Stage>, End) Chosen(Random r)
    {
        var start = r.Next(3) == 0 ? Starts[r.Next(Starts.Length)] : Starts[0];
        List<Stage> stages = [.. Enumerable.Range(0, r.Next(1, 7)).Select(_ => r.Next(5) < 3 ? Attach[r.Next(Attach.Length)] : Over[r.Next(Over.Length)])];
        return (start, stages, Ends[r.Next(Ends.Length)]);
    }
}
