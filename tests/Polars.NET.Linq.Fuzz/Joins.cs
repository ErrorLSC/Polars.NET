#nullable disable warnings
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.NET.Linq.Fuzz;

public record Line(int Id, int SaleId, int? ShopId, double Amount, string? Note);

/// <summary>A row of joined tables: a sale, and a shop, another sale and a line each of which may be missing.</summary>
public record R4(Sale A, Shop? B, Sale? C, Line? D);

/// <summary>
/// Combinations of joins over four tables: a sale row, then stages that each join one table into a place of the row (B a shop,
/// C another sale, D a line), in one of several ways (Join, GroupJoin with DefaultIfEmpty, LeftJoin, a correlated SelectMany,
/// with a condition beside the key, the first row of each, semi and anti joins) on one of several keys (plain, nullable, read from a
/// place an earlier stage filled or left empty, composite), mixed with steps over the joined rows; or a query of several joins
/// written in query syntax. Compared with LINQ to Objects in order. Usage: <c>joins &lt;seed&gt; &lt;count&gt; [show-refused]</c>,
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
        B(s => s.Q.Select(x => new R4(x, null, null, null))),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id join z in s.O on k.Id equals z.K select new R4(x, k, z, null)),
        B(s => from x in s.Q join d in s.L on x.Id equals d.SaleId join k in s.Y on d.ShopId equals (int?)k.Id select new R4(x, k, null, d)),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id into ks from k in ks.DefaultIfEmpty() join d in s.L on x.Id equals d.SaleId into ds from d in ds.DefaultIfEmpty() select new R4(x, k, null, d)),
        B(s => from x in s.Q let w = x.K * 2 join z in s.O on w equals z.K where z.D > x.D select new R4(x, null, z, null)),
        B(s => from x in s.Q from k in s.Y where k.Id == x.K || k.W == x.N select new R4(x, k, null, null)),
        B(s => from x in s.Q join z in s.O on new { x.K, x.B } equals new { z.K, z.B } join k in s.Y on z.N equals k.W select new R4(x, k, z, null)),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id into ks select new R4(x, ks.OrderBy(k => k.Id).FirstOrDefault(), null, null)),
        B(s => from d in s.L join x in s.Q on d.SaleId equals x.Id join z in s.O on x.K equals z.K into zs from z in zs.DefaultIfEmpty() select new R4(x, null, z, d)),
        B(s => from x in s.Q from d in s.L.Where(d => d.SaleId == x.Id).OrderByDescending(d => d.Amount).ThenBy(d => d.Id).Take(1) join k in s.Y on d.ShopId equals (int?)k.Id select new R4(x, k, null, d)),
        B(s => s.Q.Join(s.O, x => x.K, z => z.K, (x, z) => new { x, z }).Join(s.Y, p => p.z.N, k => k.W, (p, k) => new R4(p.x, k, p.z, null))),
        B(s => from x in s.Q join z in s.O on x.K equals z.K orderby z.Id, x.Id select new R4(x, null, z, null)),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id group x by k into g from x in g select new R4(x, g.Key, null, null)),
        B(s => from x in s.Q join z in s.Q on x.K equals z.K where x.Id < z.Id select new R4(x, null, z, null)),
        B(s => from x in s.Q join z in s.O on x.K equals z.K join d in s.L on z.Id equals d.SaleId into ds select new R4(x, null, z, ds.OrderBy(d => d.Id).FirstOrDefault())),
        B(s => from x in s.Q where s.Y.Any(k => k.Id == x.K) join d in s.L on x.Id equals d.SaleId select new R4(x, null, null, d)),
        B(s => s.Q.RightJoin(s.Y, x => x.K, k => k.Id, (x, k) => new R4(x ?? Extra, k, null, null))),
        B(s => from x in s.Q join k in s.Y on x.K equals k.Id let n = s.L.Count(d => d.ShopId == k.Id) where n > 0 join z in s.O on n equals z.K select new R4(x, k, z, null)),
        B(s => from x in s.Q join z in s.O on x.Id equals z.Id join k in s.Y on z.K equals k.Id into ks from k in ks.DefaultIfEmpty() where k == null || k.W != null select new R4(x, k, z, null)),
        B(s => s.Q.GroupJoin(s.L, x => x.Id, d => d.SaleId, (x, ds) => new { x, ds }).SelectMany(p => p.ds.DefaultIfEmpty(), (p, d) => new { p.x, d }).Join(s.Y, p => p.x.K, k => k.Id, (p, k) => new R4(p.x, k, null, p.d))),
        B(s => from x in s.Q join d in s.L on x.Id equals d.SaleId into ds from d in ds.Where(d => d.Amount > 0.5).DefaultIfEmpty() select new R4(x, null, null, d)),
        B(s => from k in s.Y join x in s.Q on k.Id equals x.K into xs from x in xs select new R4(x, k, xs.OrderByDescending(z => z.Id).First(), null)),
    ];

    private enum Way { Inner, GroupLeft, LeftJoin, Correlated, Theta, Lateral, Semi, Anti }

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

    private static IQueryable<R4> Join<T, K>(Way way, IQueryable<R4> rows, IQueryable<T> table, Expression<Func<R4, K>> outer, Expression<Func<T, K>> inner,
        Expression<Func<R4, T, R4>> make, Expression<Func<T, int>> order, Expression<Func<R4, T, bool>> theta, bool captured)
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
                return rows.SelectMany(Expression.Lambda<Func<R4, IEnumerable<T>>>(where, r), make);
            case Way.Lateral:
                var first = Expression.Call(typeof(Queryable), nameof(Queryable.Take), [typeof(T)],
                    Expression.Call(typeof(Queryable), nameof(Queryable.OrderBy), [typeof(T), typeof(int)], where, Expression.Quote(order)), Expression.Constant(1));
                return rows.SelectMany(Expression.Lambda<Func<R4, IEnumerable<T>>>(first, r), make);
            default:
                Expression any = Expression.Call(typeof(Queryable), nameof(Queryable.Any), [typeof(T)], source, Expression.Quote(Expression.Lambda<Func<T, bool>>(matches, t)));
                return rows.Where(Expression.Lambda<Func<R4, bool>>(way == Way.Semi ? any : Expression.Not(any), r));
        }
    }

    /// <summary><c>(x, t) =&gt; make(row(x), t)</c>: the result made of the row a pair holds.</summary>
    private static Expression<Func<X, T, R4>> Inlined<X, T>(IQueryable<X> pairs, Expression<Func<X, R4>> row, Expression<Func<R4, T, R4>> make) =>
        Expression.Lambda<Func<X, T, R4>>(Replaced(make.Body, (make.Parameters[0], row.Body)), row.Parameters[0], make.Parameters[1]);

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

    private static readonly Stage[] Attach =
    [
        // B, a shop.
        .. Ways(Shops, r => r.A.K, k => k.Id, (r, k) => new R4(r.A, k, r.C, r.D), k => k.Id, (r, k) => k.Name != r.A.S, true),
        .. Ways(Shops, r => r.A.N, k => k.W, (r, k) => new R4(r.A, k, r.C, r.D), k => k.Id, (r, k) => k.Id >= r.A.K, true),
        .. Ways(Shops, r => r.C == null ? (int?)null : r.C.K, k => (int?)k.Id, (r, k) => new R4(r.A, k, r.C, r.D), k => k.Id, (r, k) => k.W != r.A.N, true),
        .. Ways(Shops, r => r.D == null ? null : r.D.ShopId, k => (int?)k.Id, (r, k) => new R4(r.A, k, r.C, r.D), k => k.Id, (r, k) => r.D!.Amount < k.Id + 1, true),
        .. Ways(Shops, r => new { K = r.A.K, B = r.A.B }, k => new { K = k.Id, B = k.W != null }, (r, k) => new R4(r.A, k, r.C, r.D), k => k.Id, (r, k) => true, false),
        .. Ways(Shops, r => r.A.T, k => k.Name, (r, k) => new R4(r.A, k, r.C, r.D), k => k.Id, (r, k) => k.W != null, true),
        // C, another sale.
        .. Ways(Sales, r => r.A.D, z => z.D, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.Id > r.A.Id, true),
        .. Ways(Sales, r => r.A.E, z => z.E, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.K != r.A.K, true),
        .. Ways(Sales, r => r.A.Day, z => z.Day, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => true, true),
        .. Ways(Sales, r => r.A.S, z => z.S, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.T == r.A.T, true),
        .. Ways(Sales, r => r.A.K, z => z.K, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.Id != r.A.Id, true),
        .. Ways(Sales, r => r.A.N, z => z.N, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.D > r.A.D, true),
        .. Ways(Sales, r => r.B == null ? (int?)null : r.B.Id, z => (int?)z.K, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.T != r.B!.Name, true),
        .. Ways(Sales, r => r.D == null ? (int?)null : r.D.SaleId, z => (int?)z.Id, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => z.E != r.A.E, true),
        .. Ways(Sales, r => new { r.A.K, r.A.E }, z => new { z.K, z.E }, (r, z) => new R4(r.A, r.B, z, r.D), z => z.Id, (r, z) => true, false),
        // D, a line.
        .. Ways(Lines, r => r.A.D, d => d.Amount, (r, d) => new R4(r.A, r.B, r.C, d), d => d.Id, (r, d) => d.SaleId != r.A.Id, true),
        .. Ways(Lines, r => r.A.T, d => d.Note, (r, d) => new R4(r.A, r.B, r.C, d), d => d.Id, (r, d) => d.ShopId != null, true),
        .. Ways(Lines, r => r.A.Id, d => d.SaleId, (r, d) => new R4(r.A, r.B, r.C, d), d => d.Id, (r, d) => d.Amount >= r.A.D, true),
        .. Ways(Lines, r => r.C == null ? (int?)null : r.C.Id, d => (int?)d.SaleId, (r, d) => new R4(r.A, r.B, r.C, d), d => d.Id, (r, d) => d.Note != r.A.T, true),
        .. Ways(Lines, r => r.B == null ? (int?)null : r.B.Id, d => d.ShopId, (r, d) => new R4(r.A, r.B, r.C, d), d => d.Id, (r, d) => d.SaleId != r.A.Id, true),
        .. Ways(Lines, r => new { S = r.A.Id, H = r.B == null ? -1 : r.B.Id }, d => new { S = d.SaleId, H = d.ShopId ?? -1 }, (r, d) => new R4(r.A, r.B, r.C, d), d => d.Id, (r, d) => true, false),
    ];

    /// <summary>Steps over the joined rows.</summary>
    private static readonly Stage[] Over =
    [
        P((j, s) => j.Where(r => r.B != null)), P((j, s) => j.Where(r => r.C == null)), P((j, s) => j.Where(r => r.D != null && r.D.Amount > 1)),
        P((j, s) => j.Where(r => (r.B == null ? "-" : r.B.Name) != "two")), P((j, s) => j.Where(r => r.C == null || r.C.D >= r.A.D)), P((j, s) => j.Where(r => r.A.K == (r.B == null ? -1 : r.B.Id))),
        P((j, s) => j.Where(r => s.L.Any(d => d.SaleId == r.A.Id && d.ShopId == (r.B == null ? (int?)null : r.B.Id)))), P((j, s) => j.Where(r => s.O.Count(z => z.K == r.A.K) > (r.C == null ? 0 : 1))),
        P((j, s) => j.OrderBy(r => r.B == null ? -1 : r.B.Id).ThenBy(r => r.A.Id).ThenBy(r => r.C == null ? -1 : r.C.Id).ThenBy(r => r.D == null ? -1 : r.D.Id)), P((j, s) => j.OrderByDescending(r => r.A.Id)),
        P((j, s) => j.OrderBy(r => r.D == null ? (double?)null : r.D.Amount)), P((j, s) => j.Distinct()), P((j, s) => j.DistinctBy(r => r.B)), P((j, s) => j.DistinctBy(r => new { r.A.K, C = r.C == null })),
        P((j, s) => j.Take(4)), P((j, s) => j.Skip(1)), P((j, s) => j.Where((r, i) => i % 2 == 0)), P((j, s) => j.Select(r => new R4(r.A, null, r.C, r.D))), P((j, s) => j.Select(r => new R4(r.C ?? r.A, r.B, r.A, r.D))),
        P((j, s) => j.GroupBy(r => r.B).SelectMany(g => g.Take(2))), P((j, s) => j.Concat(j)), P((j, s) => j.Where(r => r.D == null || r.B == null || r.D.ShopId == r.B.Id)),
        P((j, s) => from r in j join k in s.Y on r.A.K equals k.Id select new R4(r.A, k, r.C, r.D)), P((j, s) => from r in j let c = r.C ?? r.A where c.K > 0 select new R4(r.A, r.B, c, r.D)),
        P((j, s) => j.Join(j, a => a.A.Id, b => b.A.Id, (a, b) => new R4(a.A, b.B, a.C, b.D))), P((j, s) => from a in j join b in j on a.B equals b.B select new R4(a.A, a.B, b.A, a.D)),
        P((j, s) => j.GroupBy(r => r.A.K).Select(g => new R4(g.OrderBy(r => r.A.Id).First().A, null, g.OrderByDescending(r => r.A.Id).First().A, null))),
        P((j, s) => j.GroupBy(r => r.B).Select(g => new R4(g.OrderBy(r => r.A.Id).Last().A, g.Key, null, null))),
        P((j, s) => j.RightJoin(s.Y, r => r.A.K, k => k.Id, (r, k) => new R4(r == null ? Extra : r.A, k, r == null ? null : r.C, r == null ? null : r.D))),
        P((j, s) => from r in j join d in s.L on r.A.Id equals d.SaleId into ds select new R4(r.A, r.B, r.C, ds.OrderByDescending(d => d.Amount).ThenBy(d => d.Id).FirstOrDefault())),
        P((j, s) => j.Where(r => r.C != null && r.B != null && r.C.K == r.B.Id)), P((j, s) => j.SelectMany(r => s.Y.Where(k => k.Id == r.A.K || k.W == r.A.N), (r, k) => new R4(r.A, k, r.C, r.D))),
        P((j, s) => j.OrderBy(r => r.C == null ? "" : r.C.S).ThenBy(r => r.A.Id).Skip(1).Take(5)), P((j, s) => j.Select(r => new R4(r.A, r.B, r.D == null ? null : r.A, r.D))),
    ];

    private static readonly End[] Ends =
    [
        E((j, s) => j), E((j, s) => j.Count()), E((j, s) => j.Any(r => r.D == null)), E((j, s) => j.Max(r => r.A.Id)), E((j, s) => j.FirstOrDefault(r => r.C != null)),
        E((j, s) => j.Select(r => new { r.A.Id, B = r.B == null ? null : r.B.Name, C = r.C == null ? (int?)null : r.C.Id, D = r.D == null ? (double?)null : r.D.Amount })),
        E((j, s) => j.GroupBy(r => r.B == null ? -1 : r.B.Id).Select(g => new { g.Key, N = g.Count(), S = g.Sum(r => r.D == null ? 0 : r.D.Amount), C = g.Count(r => r.C != null) })),
        E((j, s) => j.GroupBy(r => r.B).Select(g => new { g.Key, Ids = g.Select(r => r.A.Id).ToList() })), E((j, s) => j.GroupBy(r => new { r.A.K, HasC = r.C != null }).Select(g => new { g.Key, M = g.Max(r => r.A.D) })),
        E((j, s) => j.Select(r => r.B).Distinct()), E((j, s) => j.Select(r => r.C).Where(c => c != null)), E((j, s) => j.Sum(r => r.D == null ? 0 : r.D.Amount)),
        E((j, s) => j.CountBy(r => r.B == null ? "-" : r.B.Name)), E((j, s) => j.Select((r, i) => new { i, r.A.Id, D = r.D == null ? -1 : r.D.Id })),
        E((j, s) => j.Select(r => new { r.A.Id, N = s.L.Count(d => d.SaleId == r.A.Id), M = s.L.Where(d => d.ShopId == (r.B == null ? (int?)null : r.B.Id)).Max(d => (double?)d.Amount) })),
        E((j, s) => j.GroupBy(r => r.A.Id).Select(g => new { g.Key, Shops = g.Select(r => r.B).Distinct().Count(), Lines = g.Where(r => r.D != null).Select(r => r.D!.Id).OrderBy(i => i).ToList() })),
        E((j, s) => from r in j join k in s.Y on r.A.N equals k.W into ks select new { r.A.Id, N = ks.Count(), F = ks.Select(k => k.Name).FirstOrDefault() }),
        E((j, s) => j.Select(r => new { r.A.Id, r.B, r.D })), E((j, s) => j.Where(r => r.B != null).Select(r => r.B!).GroupBy(k => k.Name).Select(g => new { g.Key, N = g.Count() })),
        E((j, s) => j.Select(r => r.D == null ? r.A.D : r.D.Amount).DefaultIfEmpty(-1).Max()), E((j, s) => j.OrderBy(r => r.A.Id).ThenBy(r => r.B == null ? -1 : r.B.Id).Select(r => r.A.Id).Distinct()),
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

    private static (Kind Kind, string Want, string Got) Run(Data data, Start start, IReadOnlyList<Stage> stages, End end)
    {
        object? Over(Src s) => end.Run(stages.Aggregate(start.Run(s), (rows, stage) => stage.Run(rows, s)), s);
        string want;
        try { want = Steps.Text(Over(new(data.Rows.AsQueryable(), data.Others.AsQueryable(), data.Shops.AsQueryable(), data.Lines.AsQueryable()))); }
        catch (Exception e) { return (Kind.RefThrows, Steps.Cause(e).GetType().Name, ""); }
        using DataFrame rows = DataFrame.From<Sale>(data.Rows), others = DataFrame.From<Sale>(data.Others), shops = DataFrame.From<Shop>(data.Shops), lines = DataFrame.From<Line>(data.Lines);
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

    public static void Run(long seed, int count, bool showRefused, bool each = false)
    {
        Dictionary<Kind, int> kinds = [];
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
            var (kind, _, _) = Run(data, start, stages, end);
            kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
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
        foreach (var (n, report) in findings.Values.Concat(refusals.Values).OrderByDescending(f => f.Count)) Console.WriteLine($"\n--- x{n} {report}");

        static (Start, List<Stage>, End) Chosen(Random r)
        {
            var start = r.Next(3) == 0 ? Starts[r.Next(Starts.Length)] : Starts[0];
            List<Stage> stages = [.. Enumerable.Range(0, r.Next(1, 7)).Select(_ => r.Next(5) < 3 ? Attach[r.Next(Attach.Length)] : Over[r.Next(Over.Length)])];
            return (start, stages, Ends[r.Next(Ends.Length)]);
        }

        static string Cut(string text) => text.Length > 900 ? text[..900] + ".." : text;
    }
}
