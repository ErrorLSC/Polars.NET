using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Entities that may be missing (the other side of a left join) as keys of groups and in them, keys asked whether they are null,
/// and objects that a condition chooses or leaves out (<c>k == null ? null : new Y(k.Id)</c>), compared with LINQ to Objects.
/// </summary>
public class LinqMissingKeyTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private record Y(int Id, string Name);
    private record Opt(int? A, string B);
    private record One(int? A);
    private record Pair(int First, int Second);
    private class S { public int A { get; set; } public string B { get; set; } public override string ToString() => $"S{A}{B}"; }
    private class Valid { public Valid(int a, string b) { if (b.Length != 1) throw new ArgumentException(b); A = a; B = b; } public int A { get; } public string B { get; } public override string ToString() => $"V{A}{B}"; }
    private class Ctor(int a, string b) { public int A { get; } = a; public string B { get; } = b + "!"; public override string ToString() => $"C{A}{B}"; }
    private record Own2(int A) { public int A { get; } = A * 2; }
    private class P(int a, string b) { public int A => a; public string B { get; } = b; public override string ToString() => $"P{A}{B}"; }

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

    private record Side(X A, Y B);

    /// <summary>A row that holds entities, the other side of a join among them, is a key itself (<c>GroupBy(p => p)</c>).</summary>
    [Fact]
    public void A_row_holding_entities_is_a_key()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.K, B = k }).GroupBy(p => p).Select(g => new { g.Key.K, g.Key.B, N = g.Count() }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new Side(x, k)).GroupBy(p => p).Select(g => new { g.Key, N = g.Count() }).ToList());
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { x.N, x.V, B = k }).Where(p => p.V > 2).GroupBy(p => p).Select(g => new { g.Key.N, g.Key.B.Name, Count = g.Count() }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.N, B = k }).Where(p => p.B != null).GroupBy(p => p).Select(g => new { g.Key.N, g.Key.B.Name, Count = g.Count() }).ToList());
    }

    /// <summary>
    /// Distinct rows that hold the other side of a join go by what the row reads: the other columns of the join told the rows
    /// without a match apart (<c>new { k }</c> kept a null row for each).
    /// </summary>
    [Fact]
    public void Distinct_rows_holding_a_joined_entity()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { k }).Distinct().ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { k }).Distinct().Count());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { k }).Distinct().Where(p => p.k != null).Select(p => p.k.Name).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.N, k }).Distinct().OrderBy(p => p.N).Take(3).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() join j in y on x.K equals j.Id into js from j in js.DefaultIfEmpty() select new { j }).Distinct().ToList());
        Same((q, y) => q.LeftJoin(y, x => x.V, k => k.Id, (x, k) => new { k }).Distinct().ToList());
        Same((q, y) => (from x in q join k in y on x.K equals k.Id select new { k }).Distinct().ToList());
        Same((q, y) => (from x in q from k in y where k.Id < x.K select new { k }).Distinct().ToList());
        // Members computed beside the entity count too.
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { k, n = x.V % 2 }).Distinct().ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = x.K * 10 select new { k, m }).Distinct().ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() join j in y on x.K equals j.Id select new { k, j.Name, t = j.Id + x.K }).Distinct().ToList());
    }

    /// <summary>
    /// An object a `let` names after a left join that is there in every row (`let m = k ?? new Y(0, "none")`, one built in
    /// place) is held as its members' values: it was refused.
    /// </summary>
    [Fact]
    public void An_object_a_let_names_after_a_left_join()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") select m.Name).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? new Y(0, "none") : k select m.Name).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k != null ? k : new Y(-1, "none") select m.Id).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") select new { x.Id, m.Name, MId = m.Id }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") where m.Id > 0 select x.Id).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") orderby m.Name, x.Id select x.Id).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") select m).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") select new { x.Id, m }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") group x by m.Name into g select new { g.Key, n = g.Count() }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(x.Id * 10, "none") select m.Id).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = new Y(x.Id, "a") select m.Name).ToList());
    }

    /// <summary>
    /// An object a `let` names after a left join that may be null (`let m = k == null ? null : new Y(..)`) is one value of
    /// the row, a struct: null where it is not there, apart from an object of nulls. It was refused.
    /// </summary>
    [Fact]
    public void An_object_a_let_names_after_a_left_join_that_may_be_null()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id, k.Name) select m == null ? "-" : m.Name).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id, k.Name) select new { x.Id, m }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id * 2, k.Name) where m != null && m.Id > 4 select x.Id).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id, k.Name) orderby m == null ? "" : m.Name, x.Id select x.Id).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id, k.Name) let n = m == null ? 0 : m.Id select new { x.Id, n }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id, k.Name) select m ?? new Y(0, "none")).ToList());
        // An object of nulls (One(null)) is one, a null is none.
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null || k.Id > 2 ? null : new One(null) select m).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null || k.Id > 2 ? null : new One(null) select m).Distinct().ToList());
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        var query = from x in rows.AsQueryable<X>() join k in names.AsQueryable<Y>() on x.V equals k.Id into ks from k in ks.DefaultIfEmpty()
                    let m = k == null ? null : new Y(k.Id, k.Name) select new { x.Id, m };
        Assert.Equal("[Query Plan - 100% Native Pushdown]", query.Explain().Split('\n')[0].TrimEnd());
    }

    /// <summary>
    /// An object built of the entities of a left join's row (`new { x.Id, Inner = new { k } }`, a tuple of them, deeper) is
    /// one value: it failed to build ("Member 'Inner' has no column"), or ran in .NET beside a `let`'s object.
    /// </summary>
    [Fact]
    public void An_object_of_a_left_joins_entities_is_one_value()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, Inner = new { k } }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, Inner = ValueTuple.Create(x, k) }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, A = new { B = new { k } } }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, Inner = new { k } }).Where(r => r.Inner.k != null).Select(r => r.Inner.k.Name).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { Inner = new { k } }).Distinct().ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k == null ? null : new Y(k.Id, k.Name) select new { x.Id, Inner = new { m, k } }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() let m = k ?? new Y(0, "none") select new { x.Id, Inner = new { m } }).ToList());
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        var query = from x in rows.AsQueryable<X>() join k in names.AsQueryable<Y>() on x.V equals k.Id into ks from k in ks.DefaultIfEmpty()
                    select new { x.Id, Inner = new { k } };
        Assert.Equal("[Query Plan - 100% Native Pushdown]", query.Explain().Split('\n')[0].TrimEnd());
    }

    /// <summary>Members that differ in case alone beside an entity of a join: they were looked up ignoring case, and failed as ambiguous.</summary>
    [Fact]
    public void Members_that_differ_in_case_beside_a_joined_entity()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.K, k }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.K, k }).Distinct().ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.K, k }).Where(p => p.k != null && p.K > 1).Select(p => p.k.Name).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.K, k }).GroupBy(p => p.k).Select(g => new { g.Key, n = g.Count() }).ToList());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { id = x.Id, ID = x.K, k }).OrderBy(p => p.ID).ThenBy(p => p.id).ToList());
    }

    /// <summary>One group of the rows without a match, whose key is null.</summary>
    [Fact]
    public void A_missing_entity_is_a_key()
    {
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select g.Key);
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g where g.Key == null select new { n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g where g.Key != null select new { g.Key.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g where g.Key != null select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { N = g.Key == null ? "-" : g.Key.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { M = g.Key == null, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g orderby g.Count() descending, g.Key == null select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from x in g select new { g.Key, x.Id });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from x in g where g.Key == null select new { x.Id, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x.Id by k into g select new { g.Key, n = g.Sum() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group k by k into g select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group new { x, k } by k into g select new { g.Key, n = g.Max(p => p.x.Id) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { g.Key, F = g.First().Id });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { g.Key, L = g.ToList() });
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => p.k, (k, e) => new { k, n = e.Count() }));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => p.k, p => p.x.V, (k, e) => new { k, n = e.Sum() }));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select k).GroupBy(k => k).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.LeftJoin(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => p.k).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.RightJoin(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => p.k).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.Select(x => new { x.V, x.N }).RightJoin(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => p.x).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.Select(x => new { x.V, x.N }).RightJoin(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => p.x).Select(g => new { M = g.Key == null, n = g.Count() }));
        Same((q, y) => q.Select(x => new { x.V, x.N }).Join(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => p.x).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.Select(x => new { x.V, x.N }).Join(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => p.x).Select(g => new { g.Key.N, n = g.Count() }));
        Same((q, y) => q.Join(y, x => x.K, k => k.Id, (x, k) => new { x = new Opt(x.O, null), k }).GroupBy(p => p.x).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => from a in q select new { a.Id, G = (from x in q where x.K == a.K join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select g.Count()).Max() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from x in g where x.V == g.Max(z => z.V) orderby x.Id select new { g.Key, x.Id, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from x in g.OrderByDescending(z => z.Id).Take(1) select new { g.Key, x.Id });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { g.Key, n = g.Count() } into r where r.Key != null orderby r.Key.Name select new { r.Key.Name, r.n });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { g.Key, n = g.Count() } into r join j in y on r.n equals j.Id select new { r.Key, j.Name });
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { g.Key, n = g.Count() }).Where(r => r.Key == null).Select(r => r.n));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select g.Key).Count(k => k == null));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select g.Key).Where(k => k != null).OrderBy(k => k.Name));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => p.k).Select(g => new { g.Key, n = g.Count() }).GroupBy(p => p.Key).Select(g => new { g.Key, s = g.Sum(p => p.n) }));
        Same((q, y) => from a in q select new { a.Id, G = (from x in q where x.K == a.K join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select g.Key == null ? 100 : g.Count()).Max() });
    }

    [Fact]
    public void A_missing_entity_in_a_key()
    {
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g select new { g.Key.k, g.Key.K, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g where g.Key.k == null select new { g.Key.K, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g where g.Key.k != null orderby g.Key.k.Name select new { g.Key.k.Name, g.Key.K, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { x.K, k } into g from x in g select new { g.Key.k, x.Id });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by ValueTuple.Create(k, x.K) into g select new { g.Key.Item1, g.Key.Item2, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() join j in y on x.K equals j.Id into js from j in js.DefaultIfEmpty() group x by new { k, j } into g select new { g.Key.k, g.Key.j, n = g.Count() });
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => new { p.k, p.x.K }, (k, e) => new { k, n = e.Count() }));
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g where g.Key.k == null ? g.Count() > 0 : g.Key.k.Id > 1 select new { g.Key.k, g.Key.K });
        Same((q, y) => q.Select(x => new { x.V, x.N }).RightJoin(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => new { p.x, p.k.Id }).Select(g => new { g.Key.x, n = g.Count() }));
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by new { k, x.K } into g select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by new { k, x.K } into g where g.Key.k != null select new { g.Key.k, n = g.Count() });
        Same((q, y) => q.Select(x => new { x.V, x.N }).Join(y, x => x.V, k => k.Id, (x, k) => new { x, k }).GroupBy(p => new { p.x, p.k.Id }).Select(g => new { g.Key.x, n = g.Count() }));
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by new { k, x.K } into g from x in g select new { x.Id, c = g.Count(z => z.V > g.Key.K) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by new { x.K, k } into g from x in g select new { x.Id, c = g.Count(z => z.Id > g.Key.k.Id) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by new { k, x.K } into g select new { g.Key.K, c = g.Count(z => z.V > g.Key.K) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K });
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => new { p.k, p.x.K }, p => p.x).ToList().Select(g => g.Key));
    }

    /// <summary>Their rows hold the sequence of the join (<c>into ks</c>), which is no column.</summary>
    [Fact]
    public void Groups_as_the_result_after_a_left_join()
    {
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k);
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k).OrderByDescending(g => g.Count()).Take(1).Select(g => g.Key));
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k);
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k).SelectMany(g => g.Take(1)).Select(x => x.Id));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k).First(g => g.Key == null).Count());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k).Count());
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k).ToDictionary(g => g.Key == null ? "-" : g.Key.Name, g => g.Count()).OrderBy(p => p.Key));
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks group x by k.Name);
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by x.K);
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => p.k));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => p.k).ToList().Select(g => g.Key));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).GroupBy(p => p.k, p => p.x));
    }

    /// <summary>Also one whose members are all null.</summary>
    [Fact]
    public void A_key_that_is_there_is_not_null()
    {
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g where g.Key != null select new { g.Key, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g where g.Key == null select new { n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g select new { N = g.Key == null ? "-" : g.Key.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g select new { M = g.Key == null, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g select g.Key);
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g orderby g.Count() descending, g.Key.Id select new { g.Key.Name, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g from x in g where g.Key != null select new { g.Key, x.Id });
        Same((q, y) => q.GroupBy(x => new { x.K }).Where(g => g.Key != null).Select(g => new { g.Key.K, n = g.Count() }));
        Same((q, y) => y.GroupBy(k => k).Where(g => g.Key != null).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.Select(x => new Opt(x.O, null)).GroupBy(p => p).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.Select(x => new Opt(x.O, null)).GroupBy(p => p).Select(g => g.Key));
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g from x in g select new { x.Id, c = g.Count(z => z.Id > g.Key.Id) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id group x by k into g select new { g.Key, c = g.Count(z => z.Id > g.Key.Id) });
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = g.Count() > 1 ? new Y(g.Count(), "m") : null }));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.Count() > 1 ? new Y(g.Count(), "m") : null));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.Count() > 1 ? g.First() : null));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, F = g.Count() > 1 ? g.OrderBy(z => z.V).First() : null }));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.Where(z => z.V > 4).FirstOrDefault() ?? g.First()));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, F = g.Where(z => z.V > 4).FirstOrDefault() ?? g.First() }));
        Same((q, y) => q.GroupBy(x => new { x.K, x.N }).Select(g => new { A = g.Key ?? null, n = g.Count() }));
        Same((q, y) => q.GroupBy(x => new { x.K, x.O }).Where(g => g.Key != null && g.Key.O == null).Select(g => new { g.Key.K, n = g.Count() }));
        Same((q, y) => q.GroupBy(x => new { x.K, x.O }, (k, e) => new { M = k == null, k.O, n = e.Count() }));
        Same((q, y) => from g in q.GroupBy(x => new { x.K, x.O }) from x in g where g.Key != null select new { x.Id, g.Key });
        Same((q, y) => from g in q.GroupBy(x => new { x.K, x.O }) from x in g select new { x.Id, c = g.Count(z => z.V > g.Key.K), d = g.Count(z => z.O == g.Key.O) });
        Same((q, y) => q.GroupBy(x => x.O).Where(g => g.Key == null).Select(g => g.Count()));
        Same((q, y) => q.Select(x => new { x.Id, o = new Opt(x.O, null) }).GroupBy(p => p.o).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => q.Select(x => new { x.Id, o = new Opt(x.O, null) }).GroupBy(p => new { p.o }).Select(g => new { g.Key.o, n = g.Count() }));
    }

    [Fact]
    public void Objects_a_condition_chooses()
    {
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).DistinctBy(p => p.k));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, k }).DistinctBy(p => new { p.k, p.x.K }));
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x, a = k == null ? null : new Y(k.Id, k.Name) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k == null ? null : new Y(k.Id, k.Name) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k != null ? new Y(k.Id, k.Name) : null });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select k == null ? null : new Y(k.Id, k.Name));
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k == null ? new Y(0, "-") : new Y(k.Id, k.Name) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k ?? new Y(0, "-") });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k == null ? null : k });
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Y(x.V, x.N) : null }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new { x.V, x.N } : null }));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select k).Distinct());
        Same((q, y) => q.Select(x => x.V > 4 ? new Y(x.V, x.N) : null));
        Same((q, y) => q.Select(x => x.V > 4 ? new Y(x.V, x.N) : new Y(0, "-")));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Y(x.V, x.N) : new Y(0, "-") }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Y(x.V, x.N) : null }).Where(p => p.a != null).Select(p => p.a.Name));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Y(x.V, x.N) : null }).OrderBy(p => p.a == null).ThenBy(p => p.Id).Select(p => new { p.Id, p.a }));
        Same((q, y) => q.Select(x => new { x, a = x.V > 4 ? new Y(x.V, x.N) : null }).OrderBy(p => p.x.Id).Select(p => new { p.x.Id, p.a }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Opt(x.O, null) : null }));
        Same((q, y) => q.Select(x => x.V > 4 ? new Opt(x.O, null) : null));
        Same((q, y) => from x in q join k in y on x.V equals k.Id select new { x.Id, a = x.V > 2 ? new Y(k.Id, k.Name) : null });
        Same((q, y) => from x in q join k in y on x.V equals k.Id select new { x.Id, a = x.V > 2 ? k : null });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k == null ? null : new { k.Id, k.Name } });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k == null ? null : new { k.Id, k.Name } } into p where p.a != null && p.a.Id > 2 select p.a.Name);
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, a = k ?? new Y(0, "-") } into p orderby p.a.Id, p.Id select new { p.Id, p.a, p.a.Name });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select k ?? new Y(x.Id, "-"));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Opt(x.O, null) : null, b = x.V > 4 ? new Y(x.V, x.N) : new Y(x.K, "k") }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Opt(x.O, null) : null }).OrderByDescending(p => p.Id).Select(p => new { p.a, M = p.a == null }));
        Same((q, y) => q.Select(x => x.V > 4 ? new Opt(x.O, null) : x.V > 2 ? new Opt(x.V, x.N) : null));
        Same((q, y) => q.Select(x => x.V > 4 ? new Y(x.V, x.N) : x.V > 2 ? new Y(x.K, x.N) : null));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new { W = new Y(x.V, x.N), x.K } : null }));
        Same((q, y) => q.Select(x => new { x.Id, a = new { W = x.V > 4 ? new Y(x.V, x.N) : null, x.K } }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.O > 3 ? new Y(x.V, x.N) : null }));
        Same((q, y) => q.Select(x => x.O > 3 ? new Y(x.V, x.N) : null).Where(p => p != null).Select(p => p.Name));
        Same((q, y) => q.Select(x => x.O > 3 ? new Y(x.V, x.N) : null).Count(p => p == null));
        Same((q, y) => q.Select(x => x.O > 3 ? new Y(x.V, x.N) : null).Distinct());
        Same((q, y) => q.Select(x => x.O > 3 ? new S { A = x.V, B = x.N } : null));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Valid(x.V, x.N) : null }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Valid(x.V, x.N + x.N) : null }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Ctor(x.V, x.N) : null }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new Own2(x.V) : null }));
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? new P(x.V, x.N) : null }));
    }

    /// <summary>The second value of the key is the third it is grouped by: the one before it is of the same type.</summary>
    [Fact]
    public void An_aggregate_reads_its_value_of_a_key_that_holds_an_object()
    {
        Same((q, y) => from x in q group x by new { p = new Pair(x.K, -x.K), x.V } into g from x in g select new { x.Id, c = g.Count(z => z.Id > g.Key.V), d = g.Count(z => z.Id > g.Key.p.First), e = g.Count(z => z.Id > g.Key.p.Second) });
        Same((q, y) => from x in q group x by new { p = new Pair(x.K, -x.K), x.V } into g from x in g where g.Count(z => z.Id > g.Key.V) > 0 orderby x.Id select new { x.Id, g.Key.p });
    }

    [Fact]
    public void An_aggregate_asks_whether_the_key_is_null()
    {
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g from x in g select new { x.Id, c = g.Count(z => g.Key == null), d = g.Count(z => g.Key != null && z.Id > g.Key.Id) });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g from x in g where g.Count(z => g.Key.k == null) == 0 select new { x.Id, g.Key.K });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { c = g.Count(z => g.Key == null), n = g.Count() });
        Same((q, y) => from g in q.GroupBy(x => new { x.K, x.O }) from x in g select new { x.Id, c = g.Count(z => g.Key != null && z.Id > 1) });
    }

    /// <summary>A member of an entity that is not there is null, where .NET throws; so is the key CountBy gives.</summary>
    [Fact]
    public void Members_of_a_missing_key_are_null()
    {
        Assert.Equal("[five three null one two]", InEngine((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select g.Key.Name));
        Assert.Equal("[2 1 3 1 1]", InEngine((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select k).CountBy(k => k).Select(p => p.Value)));
    }

    /// <summary>A key with a missing entity beside its values is there; an object is told from none where its values can tell.</summary>
    [Fact]
    public void What_is_missing_is_told_by_its_own_values()
    {
        Own2 own = new(3);
        Y given = new(0, "-");
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.N, k }).RightJoin(y, t => t.N.Length, j => j.Id, (t, j) => new { t, j }).GroupBy(p => p.t).Select(g => new { g.Key, n = g.Count() }));
        Same((q, y) => (from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.N, k }).RightJoin(y, t => t.N.Length, j => j.Id, (t, j) => new { t, j }).GroupBy(p => p.t).Select(g => new { M = g.Key == null, n = g.Count() }));
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { A = g.Key ?? new Y(0, "-"), n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g select new { A = g.Key ?? given, n = g.Count() });
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by new { k, x.K } into g select new { A = g.Key.k ?? new Y(0, "-"), n = g.Count() });
        Same((q, y) => q.Select(x => new { x.Id, a = x.V > 4 ? null : own }));
        Same((q, y) => q.Select(x => x.V > 4 ? null : own));
        Same((q, y) => q.Select(x => x.O == null && x.V > 4 ? null : new One(x.O)));
        Same((q, y) => q.Select(x => x.O == null ? null : new One(x.O)));
        Same((q, y) => q.Select(x => x.O == null && x.N == null ? null : new Opt(x.O, x.N)));
        Same((q, y) => q.Select(x => x.O == null ? null : new Opt(x.O, null)));
    }

    [Fact]
    public void A_member_of_a_chosen_object()
    {
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select (k ?? new Y(0, "-")).Name);
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() where (k ?? new Y(9, "-")).Id > 4 select x.Id);
        Same((q, y) => q.OrderBy(x => (x.V > 4 ? new Y(x.V, x.N) : new Y(0, "-")).Name).ThenBy(x => x.Id).Select(x => (x.V > 4 ? new Y(x.V, x.N) : new Y(0, "-")).Id));
        Same((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by (k ?? new Y(0, "-")).Name into g select new { g.Key, n = g.Count() });
    }

    /// <summary>Found by the step-chain fuzzer (Polars.NET.Linq.Fuzz, Steps.cs).</summary>
    [Fact]
    public void Enums_of_whole_rows_and_the_place_of_NaN()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.OrderByDescending(x => x.Id).First()).Where(x => x.E != E.A));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.Last()).Select(x => new { x.Id, C = x.E.CompareTo(E.B), V = (int)x.E }));
        Same((q, y) => q.GroupBy(x => x.K).Where(g => g.Sum(x => x.V) > 3).Select(g => g.MinBy(x => x.Id)).Where(x => x.E != E.A).OrderBy(x => x.E));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.MaxBy(x => x.O)).Where(x => x.E == E.C).Select(x => x.Id));
        Same((q, y) => q.Select(x => x.V > 2 ? x : null).Where(x => x != null).Where(x => x.E != E.A).Select(x => x.Id));
        Same((q, y) => q.Select(x => x.D).Order());
        Same((q, y) => q.Select(x => x.D).Distinct().OrderDescending());
        Same((q, y) => q.Select(x => x.O == null ? (double?)null : x.D).OrderDescending().Take(3));
    }

    /// <summary>A condition that does not translate is not left out: its branch would be taken for every row.</summary>
    [Fact]
    public void A_condition_is_not_dropped()
    {
        Assert.Throws<PolarsPushdownException>(() => InEngine((q, y) => from a in q from b in q.Where(b => b.Id > 1).Select(b => new { b.Id, W = Own(b.K, a.K) == "1-1" ? b.V : 0 }).OrderBy(b => b.Id).Take(2) select new { A = a.Id, B = b.Id, b.W }));
    }

    private static string Own(int a, int b) => $"{a}-{b}";

    /// <summary>
    /// Groups as the result are grouped on the client of the rows as they are written, where the sequence of the join has no
    /// column: refused with the way to write it, which runs.
    /// </summary>
    [Fact]
    public void Groups_that_read_the_sequence_of_the_join_are_refused()
    {
        Assert.Contains("Select what they read first", Assert.Throws<PolarsPushdownException>(() => InEngine((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group new { x.Id, n = ks.Count() } by x.K)).Message);
        Assert.Contains("Select what they read first", Assert.Throws<PolarsPushdownException>(() => InEngine((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x.Id by ks.Count())).Message);
        Assert.Equal(
            Text((from x in Rows.AsQueryable() join k in Names.AsQueryable() on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, N = ks.Count() } into t group t by t.N).ToList()),
            InEngine((q, y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, N = ks.Count() } into t group t by t.N));
    }

    [Fact]
    public void Choices_run_in_the_engine()
    {
        using var rows = DataFrame.From<X>(Rows);
        using var names = DataFrame.From<Y>(Names);
        var q = rows.AsQueryable<X>();
        var y = names.AsQueryable<Y>();
        Native(from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, A = k == null ? null : new Y(k.Id, k.Name) });
        Native(from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select k ?? new Y(0, "-"));
        Native(q.Select(x => x.V > 4 ? new Y(x.V, x.N) : null));
        Native(from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() group x by k into g where g.Key != null select new { g.Key, N = g.Count() });
        // An object of nulls is told from none by the rows' presence.
        Native(q.Select(x => x.V > 4 ? new Opt(x.O, null) : null));
        Assert.Equal(Rows.Select(x => x.V > 4 ? new Opt(x.O, null) : null), q.Select(x => x.V > 4 ? new Opt(x.O, null) : null).ToList());

        static Kaminari.Samidare.PlanInspection Inspect<T>(IQueryable<T> query) => ((Kaminari.Samidare.IQueryExplainable)query).InspectPlan(true);
        static void Native<T>(IQueryable<T> query)
        {
            var plan = Inspect(query);
            Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasClientProjection || plan.HasUdf, plan.FormatReport());
        }
    }
}
