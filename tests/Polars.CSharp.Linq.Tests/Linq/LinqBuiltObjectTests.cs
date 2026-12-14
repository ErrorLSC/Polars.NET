using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Objects a selection builds within its rows (<c>new { g.Key, Of = new { N = g.Count() } }</c>, records, tuples, entities that are
/// keys) read by the steps after it, and objects whose constructor computes their members, compared with LINQ to Objects.
/// </summary>
public class LinqBuiltObjectTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private class S { public int A { get; set; } public string B { get; set; } = ""; public override string ToString() => $"S{A}{B}"; }
    private class Ctor { public Ctor(int a, string b) { A = a; B = b + "!"; } public int A { get; } public string B { get; } public override string ToString() => $"C{A}{B}"; }
    private class P(int a, string b) { public int A => a; public string B { get; } = b; public override string ToString() => $"P{A}{B}"; }
    private class Valid { public Valid(int a, string b) { if (b.Length != 1) throw new ArgumentException(b); A = a; B = b; } public int A { get; } public string B { get; } public override string ToString() => $"V{A}{B}"; }
    private record Wide(long Id, int V, double D, int? O, E E, char C, int[] L, string N);
    private class Trimmed(string name) { public string Name { get; } = name.Trim(); }
    private record Own2(int A) { public int A { get; } = A * 2; }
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

    private static void Refused(Func<IQueryable<X>, object> query)
    {
        using var rows = DataFrame.From<X>(Rows);
        Assert.Throws<PolarsPushdownException>(() => Text(query(rows.AsQueryable<X>())));
    }

    [Fact]
    public void Steps_read_objects_built_of_a_group()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).OrderBy(p => p.a.n).ThenBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count(), s = g.Sum(x => x.V) } }).Where(p => p.a.n > 1 && p.a.s > 5).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count(), b = new { m = g.Max(x => x.V) } } }).OrderByDescending(p => p.a.b.m).ThenBy(p => p.Key).Select(p => new { p.Key, p.a.b.m, p.a }));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = ValueTuple.Create(g.Count(), g.Min(x => x.V)) }).OrderBy(p => p.a.Item2).ThenBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new Y(g.Count(), g.Min(x => x.N)) }).OrderBy(p => p.a.Id).ThenBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new S { A = g.Count(), B = g.Min(x => x.N) } }).OrderBy(p => p.a.A).ThenBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Where(g => g.Count() > 1).Select(g => new { g.Key, a = new { n = g.Count() } }).OrderBy(p => p.a.n).ThenBy(p => p.Key).Take(1));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Join(y, p => p.a.n, k => k.Id, (p, k) => new { p.Key, k.Name }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).GroupBy(p => p.a.n).Select(h => new { h.Key, m = h.Max(p => p.Key) }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Sum(p => p.a.n));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Select(p => p.a.n * 2).OrderBy(v => v));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Select(p => p.a).OrderBy(v => v.n));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { a = new { n = g.Count() } }).Distinct().Count());
        Same((q, y) => q.GroupBy(x => new { x.K, x.N }).Select(g => new { g.Key, a = new { n = g.Count() } }).OrderBy(p => p.a.n).ThenBy(p => p.Key.K).ThenBy(p => p.Key.N));
        Same((q, y) => q.GroupBy(x => new { x.K, x.N }).Select(g => new { K = new { g.Key.N }, n = g.Count() }).OrderBy(p => p.K.N).ThenBy(p => p.n));
        Same((q, y) => from x in q group x by x.K into g select new { g.Key, a = new { n = g.Count() } } into r where r.a.n > 1 orderby r.Key let z = r.a.n + 1 select new { r.Key, z });
        Same((q, y) => q.GroupBy(x => x.K, (k, g) => new { k, a = new { n = g.Count() } }).OrderBy(p => p.a.n).ThenBy(p => p.k));
        Same((q, y) => q.GroupBy(x => x.K, x => x.V, (k, g) => new { k, a = new { n = g.Max() } }).OrderBy(p => p.a.n).ThenBy(p => p.k));
    }

    [Fact]
    public void Terminals_read_objects_built_of_a_group()
    {
        Same((q, y) => q.Select(x => new { x.Id, a = new { n = x.V } }).Sum(p => p.a.n));
        Same((q, y) => q.Select(x => new { x.Id, a = new { n = x.V } }).Where(p => p.Id > 1).Sum(p => p.a.n));
        Same((q, y) => q.Select(x => new { x.Id, a = new { n = x.V } }).Count(p => p.a.n > 4));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Max(p => p.a.n));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Count(p => p.a.n > 1));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).First(p => p.a.n == 1));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count() } }).Select(p => p.a.n).Max());
        Same((q, y) => y.Where(k => q.Select(x => new { x.K, a = new { n = x.V } }).Any(p => p.a.n == k.Id)));
        Same((q, y) => y.Where(k => q.Select(x => new { x.K, n = x.V }).Any(p => p.n == k.Id)));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new { n = g.Count(), L = g.Select(x => x.Id).ToList() } }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).OrderBy(g => g.Key).Select(g => new { a = new { g.Key, b = new { n = g.Count() } }, t = ValueTuple.Create(g.Sum(x => x.V), g.Key) }));
        Same((q, y) => q.GroupBy(x => x.K).OrderByDescending(g => g.Count()).ThenBy(g => g.Key).Select(g => new { a = new { g.Key } }).Take(2));
        Same((q, y) => q.GroupBy(x => x.K).OrderBy(g => g.Key).Select(g => new { g.Key, a = new { g, n = g.Count() } }));
    }

    [Fact]
    public void Steps_read_an_entity_that_is_the_key()
    {
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() } into r orderby r.Key.Id select r);
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() } into r orderby r.Key.Id select new { r.Key.Name, r.n });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() } into r where r.Key.Id > 1 orderby r.n, r.Key.Name select r.Key.Name);
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() } into r orderby r.Key.Id select r.Key);
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g let n = g.Count() where n > 1 orderby g.Key.Name select new { g.Key, n });
        Same((q, y) => from x in q join k in y on x.K equals k.Id group x by k into g select new { c = g.Key, t = new { n = g.Count(), m = g.Max(x => x.V) } } into r where r.t.n > 1 orderby r.t.m, r.c.Name select new { r.c.Name, r.t.m });
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() }).Where(r => r.Key.Name != "one").Sum(r => r.n));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() }).Join(y, r => r.Key.Id, k => k.Id, (r, k) => new { r.Key.Name, N2 = k.Name, r.n }).OrderBy(p => p.Name));
        Same((q, y) => (from x in q join k in y on x.K equals k.Id group x by k into g select new { g.Key, n = g.Count() }).OrderBy(r => r.Key.Id).Select(r => new { r.Key, Id = r.n }));
        Same((q, y) => y.GroupBy(k => k).Select(g => new { g.Key, n = g.Count() }).OrderByDescending(r => r.Key.Name).Select(r => r.Key));
        Same((q, y) => y.GroupBy(k => k).Select(g => new { g.Key, n = g.Count() }).OrderByDescending(r => r.Key.Name).Select(r => new { r, Name = 1 }));
    }

    [Fact]
    public void Steps_read_records_built_in_a_row()
    {
        Same((q, y) => q.Select(x => new { x.Id, a = new Y(x.V, x.N) }).Where(p => p.a.Id > 4).OrderBy(p => p.a.Name).ThenBy(p => p.Id));
        Same((q, y) => q.Select(x => new { x.Id, a = new S { A = x.V, B = x.N } }).Where(p => p.a.A > 4).OrderBy(p => p.a.B).ThenBy(p => p.Id).Select(p => p.a));
        Same((q, y) => q.Select(x => new { x, a = new Y(x.V, x.N) }).Where(p => p.a.Id > 4).Select(p => new { p.x.Id, p.a.Name }));
        Same((q, y) => y.Select(k => new { k.Id, a = new { n = q.Count(x => x.K == k.Id) } }).Where(p => p.a.n > 1).OrderBy(p => p.a.n).ThenBy(p => p.Id));
    }

    [Fact]
    public void An_object_is_made_by_its_constructor()
    {
        Same((q, y) => q.Select(x => new { x.Id, a = new Own2(x.V) }));
        Same((q, y) => q.Select(x => new { x.Id, a = new Y(x.V, x.N) }).Where(p => p.a.Id > 4));
        Same((q, y) => q.Select(x => new Own2(x.V)));
        Same((q, y) => q.Select(x => new Own2(x.V)).Sum(p => p.A));
        Same((q, y) => q.Select(x => new Ctor(x.V, x.N)));
        Same((q, y) => q.Select(x => new { x.Id, c = new Ctor(x.V, x.N) }));
        Same((q, y) => q.Select(x => new { x.Id, c = new Ctor(x.V, x.N) }).Select(p => p.c.B));
        Same((q, y) => q.Select(x => new Own2(x.V)).Take(3));
        Same((q, y) => q.Select(x => new Own2(x.V)).First());
        Same((q, y) => q.Select(x => new Own2(x.V)).First(p => p.A > 10));
        Same((q, y) => q.Select(x => new Own2(x.V)).Count());
        Same((q, y) => q.Select(x => new Own2(x.V)).Count(p => p.A > 10));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new Own2(g.Count())).Max(p => p.A));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new Own2(g.Count())));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new Y(g.Count(), g.Min(x => x.N))).OrderBy(p => p.Id).ThenBy(p => p.Name));
        Same((q, y) => q.Select(x => new P(x.V, x.N)).Where(p => p.B == "b" && p.A > 2));
        Same((q, y) => q.Select(x => new Valid(x.V, x.N)).Where(p => p.B == "b" && p.A > 2));
        Same((q, y) => q.Select(x => new Wide(x.Id, x.V, x.D, x.O, x.E, x.C, x.L, x.N)).Where(p => p.V > 4 && p.E == E.A).OrderBy(p => p.Id).Select(p => p.Id));
        Same((q, y) => q.Select(x => new { x.Id, a = new Y(x.V, x.N) }).Where(p => p.a.Id > 4).Select(p => p.a));
    }

    /// <summary><c>Select(x => new Dto(x.Name)).Where(d => d.Name == ..)</c> compared the argument, whatever the constructor made of it, silently.</summary>
    [Fact]
    public void What_a_constructor_computes_is_not_read_as_its_arguments()
    {
        Refused(q => q.Select(x => new { x.Id, a = new Own2(x.V) }).Where(p => p.a.A > 4));
        Refused(q => q.Select(x => new { x.Id, a = new Own2(x.V) }).OrderBy(p => p.Id).Select(p => p.a));
        Refused(q => q.Select(x => new Ctor(x.V, x.N)).Where(c => c.B == "a!"));
        Refused(q => q.Select(x => new Ctor(x.V, x.N)).Select(c => c.B));
        Refused(q => q.Select(x => new Own2(x.V)).Where(p => p.A > 4));
        Refused(q => q.GroupBy(x => new Ctor(x.V, x.N)).Count());
        Refused(q => q.GroupBy(x => x.K).Select(g => new Own2(g.Count())).OrderBy(p => p.A));
        var refusal = Assert.Throws<PolarsPushdownException>(() => { using var rows = DataFrame.From<X>(Rows); _ = rows.AsQueryable<X>().Select(x => new Ctor(x.V, x.N)).Where(c => c.B == "a!").ToList(); });
        Assert.Contains("The constructor of Ctor", refusal.Message);
        // Some arguments are kept.
        Refused(q => q.Select(x => new Trimmed(x.N)).Where(p => p.Name == "a"));
        // A member that is not set has what the constructor gives it.
        Refused(q => q.GroupBy(x => x.K).Select(g => new { g.Key, a = new S { A = g.Count() } }).OrderBy(p => p.a.A).ThenBy(p => p.Key));
    }
}
