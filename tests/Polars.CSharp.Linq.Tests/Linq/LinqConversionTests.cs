using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Conversions that give another value (a floating value truncated, an enum's value) are kept wherever they stand, also around an
/// aggregate or a whole row of one value, and members of a row that differ in case alone; compared with LINQ to Objects.
/// </summary>
public class LinqConversionTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private record Cased(int A, int a);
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

    /// <summary><c>Select(x => x.D).Select(d => (int)d)</c> gave the values before the conversion to the steps after it.</summary>
    [Fact]
    public void A_conversion_of_a_row_of_one_value_is_kept()
    {
        Same((q, y) => q.Select(x => x.D).Select(d => (int)d).Where(i => i == 1));
        Same((q, y) => q.Select(x => x.D).Select(d => (int)d).Select(i => i * 2));
        Same((q, y) => q.Select(x => x.V).Select(v => (double)v).Select(v => v / 2));
        Same((q, y) => q.Select(x => x.E).Select(v => (int)v));
        Same((q, y) => q.Select(x => x.E).Select(v => (int)v).Where(v => v == 5));
        Same((q, y) => q.Select(x => x.D).Select(d => (int)d).Distinct().Count());
        Same((q, y) => q.Select(x => x.D).Select(d => (int)d).Sum());
        Same((q, y) => q.Select(x => x.D).Sum(d => (int)d));
        Same((q, y) => q.Sum(x => (int)x.D));
        Same((q, y) => q.Select(x => (int)x.D).Sum());
        Same((q, y) => q.Max(x => (int)x.E));
        Same((q, y) => q.OrderBy(x => (int)x.D).ThenBy(x => x.Id).Select(x => x.Id));
        Same((q, y) => q.DistinctBy(x => (int)x.D).Select(x => x.Id));
        Same((q, y) => q.Join(y, x => (int)x.D, k => k.Id, (x, k) => new { x.Id, k.Name }).OrderBy(p => p.Id));
        Same((q, y) => q.Join(y, x => (long)x.K, k => (long)k.Id, (x, k) => new { x.Id, k.Name }).OrderBy(p => p.Id));
        Same((q, y) => q.Select(x => new { A = (int)x.D }).Distinct().OrderBy(p => p.A));
        Same((q, y) => q.Select(x => new { x.Id, A = (int)x.D }).Where(p => p.A == 1));
        Same((q, y) => q.Select(x => new { x, A = (int)x.D }).Where(p => p.A == 1).Select(p => new { p.x.Id, p.A }));
        Same((q, y) => q.Select(x => new { k = new { A = (int)x.D, x.Id } }).Where(p => p.k.A == 1).Select(p => p.k.A * 2));
        Same((q, y) => q.Select(x => new { x, k = new { A = (int)x.D, x.Id } }).Where(p => p.k.A == 1).Select(p => p.k.A * 2));
        Same((q, y) => q.Select(x => new { A = (long)x.V }).Select(p => p.A / 2));
        Same((q, y) => q.SelectMany(x => y.Where(k => k.Id == (int)x.D), (x, k) => new { x.Id, A = (int)x.D }).OrderBy(p => p.Id));
        Same((q, y) => q.CountBy(x => (int)x.D).OrderBy(p => p.Key).Select(p => p.Key * 10 + p.Value));
    }

    /// <summary><c>Select(g => new { A = (int)g.Average(..) }).Where(p => p.A == 3)</c> compared the average.</summary>
    [Fact]
    public void A_conversion_around_an_aggregate_or_a_key_is_kept()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => (int)x.D) }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Max(x => (int)x.E) }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K, x => (int)x.D).Select(g => new { g.Key, S = g.Sum() }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K, x => new { A = (int)x.D }).Select(g => new { g.Key, S = g.Sum(p => p.A) }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Select(x => (int)x.D).ToList() }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Select(x => (int)x.D).Distinct().Count() }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Select(x => (int)x.D).Max() }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => (int)x.D).Select(g => new { g.Key, n = g.Count() }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => new { A = (int)x.D }).Select(g => new { g.Key.A, n = g.Count() }).OrderBy(p => p.A));
        Same((q, y) => q.GroupBy(x => new { A = (int)x.D, x.K }).Select(g => new { g.Key, n = g.Count() }).OrderBy(p => p.Key.A).ThenBy(p => p.Key.K));
        Same((q, y) => q.GroupBy(x => (int)x.E).Select(g => new { g.Key, n = g.Count() }).OrderBy(p => p.Key));
        Same((q, y) => q.Where(x => y.Select(k => k.Id).Contains((int)x.D)).Select(x => x.Id));
        Same((q, y) => q.Select(x => (int)x.D).Concat(y.Select(k => k.Id)).OrderBy(v => v));
        Same((q, y) => q.Select(x => (int)x.D).Union(y.Select(k => k.Id)).OrderBy(v => v));
        Same((q, y) => q.GroupBy(x => x.K).OrderBy(g => (int)g.Average(x => x.V + 0.6)).ThenBy(g => g.Key).Select(g => g.Key));
        Same((q, y) => q.GroupBy(x => x.K).Where(g => (int)g.Average(x => x.V + 0.6) == 2).Select(g => g.Key));
        Same((q, y) => q.GroupBy(x => x.K).Where(g => (int)g.Average(x => x.V + 0.6) == 2).Select(g => new { g.Key, A = g.Average(x => x.V + 0.6) }));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Average(x => x.V + 0.6), B = (int)g.Average(x => x.V + 0.6) }).OrderBy(p => p.B).ThenBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => (int)g.Average(x => x.V + 0.6)).Sum());
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, A = (int)g.Average(x => x.V + 0.6) }).OrderByDescending(p => p.A).ThenBy(p => p.Key).Select(p => p.A));
        Same((q, y) => y.Select(k => new { k.Id, A = (int)q.Where(x => x.K == k.Id).Select(x => x.V + 0.6).Sum() }).Where(p => p.A == 6));
        Same((q, y) => y.Select(k => new { k.Id, A = (int)q.Where(x => x.K == k.Id).Select(x => x.V + 0.6).Sum() }).Select(p => p.A * 2));
        Same((q, y) => y.GroupJoin(q, k => k.Id, x => x.K, (k, xs) => new { k.Id, A = (int)xs.Sum(x => x.V + 0.6) }).OrderBy(p => p.Id).Select(p => p.A * 2));
        Same((q, y) => from x in q group x by x.K into g let a = (int)g.Average(x => x.V + 0.6) where a == 2 select new { g.Key, a });
        Same((q, y) => from x in q group x by x.K into g let a = (int)g.Average(x => x.V + 0.6) orderby a, g.Key select new { g.Key, b = a * 2 });
        Same((q, y) => q.GroupBy(x => x.N).Select(g => new { g.Key, A = (int)g.Average(z => z.V + 0.5) }).Where(p => p.A == 3).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.N).Select(g => new { g.Key, A = (int)g.Average(z => z.V + 0.5) }).Sum(p => p.A));
        Same((q, y) => q.GroupBy(x => x.D).Select(g => new { K = (int)g.Key }).OrderBy(p => p.K).Select(p => p.K * 2));
        Same((q, y) => q.GroupBy(x => x.E).Select(g => new { K = (int)g.Key, n = g.Count() }).Where(p => p.K == 5));
        Same((q, y) => q.GroupBy(x => x.E).Select(g => (int)g.Key).OrderBy(p => p));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, A = (int)g.Max(z => z.E), B = g.Max(z => z.E) == E.C }).OrderBy(p => p.Key));
        Same((q, y) => q.GroupBy(x => x.K).Where(g => g.Max(z => z.E) == E.C).Select(g => g.Key).OrderBy(p => p));
        Same((q, y) => q.GroupBy(x => x.K).Where(g => g.Max(z => z.C) > 'q').Select(g => g.Key).OrderBy(p => p));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, A = (int)g.Average(z => z.D), B = (long)g.Max(z => z.D), C = (int?)g.Count(), D = (byte)g.Sum(z => z.V), E = (double)g.Count() }).OrderBy(p => p.Key));
    }

    [Fact]
    public void The_code_of_a_character_runs_in_the_engine_where_no_column_holds_it()
    {
        // It was refused: a char is stored as text, whose code is a native kernel's now.
        Same((q, y) => q.Select(x => x.C).Select(c => (int)c).Where(v => v == 97));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, A = (int)g.Max(z => z.C) }).OrderBy(p => p.Key));
    }

    [Fact]
    public void Members_that_differ_in_case_alone_are_told_apart()
    {
        Same((q, y) => q.Select(x => new { x.N, n = x.V }));
        Same((q, y) => q.Select(x => new { x.N, n = x.V }).Where(p => p.n > 3).Select(p => p.N));
        Same((q, y) => q.Select(x => new { v = x.N, V = x.V + 1 }).OrderBy(p => p.V).ThenBy(p => p.v));
        Same((q, y) => q.GroupBy(x => x.N).Select(g => new { N = g.Key, n = g.Count() }).OrderBy(p => p.N));
        Same((q, y) => q.GroupBy(x => x.N).Select(g => new { n = g.Count(), N = g.Key }).OrderBy(p => p.N));
        Same((q, y) => q.Select(x => new { x, n = x.V }).Where(p => p.n > 3).Select(p => new { p.x.N, p.n }));
        Same((q, y) => q.Select(x => new { A = x.Id, a = x.V }));
        Same((q, y) => q.Select(x => new { x.Id, I = new { x.N, n = x.V, V = 0.5, v = x.K } }));
        Same((q, y) => q.Select(x => new { x.Id, I = new Cased(x.Id, x.V) }).Select(p => p.I));
    }

    /// <summary>Nested tuples name their items alike: the inner one was read for the outer, silently.</summary>
    [Fact]
    public void A_value_named_as_a_column_of_an_entity_beside_it()
    {
        Same((q, y) => from p in q.Select(x => new { x, t = x.K }) from t in p.x.L where t > p.t select new { p.x.Id, t });
        Same((q, y) => q.Select(x => new { x, t = x.K }).SelectMany(p => p.x.L, (p, t) => new { p, t }).Where(r => r.t > r.p.t).Select(r => new { r.p.x.Id, r.t }));
        Same((q, y) => q.SelectMany(x => x.L, (x, K) => new { x, K }).Where(r => r.K > r.x.K).Select(r => new { r.x.Id, r.K }));
        Same((q, y) => from x in q from V in x.L where V > x.V select new { x.Id, V });
        Same((q, y) => from x in q from V in x.L where V > x.K orderby V, x.V select new { x.Id, V, W = x.V });
        Same((q, y) => q.Select(x => ValueTuple.Create(x, x.K)).SelectMany(p => p.Item1.L, (p, t) => ValueTuple.Create(p, t)).Where(r => r.Item2 > r.Item1.Item2).Select(r => new { r.Item1.Item1.Id, r.Item2 }));
        Same((q, y) => q.Select(x => new { x, t = x.K }).Join(y, p => p.x.K, k => k.Id, (p, k) => new { p, t = k.Id }).Where(r => r.t >= r.p.t).Select(r => new { r.p.x.Id, r.t }));
    }

    /// <summary>The value has a column of its own, whatever reads the rows next.</summary>
    [Fact]
    public void A_row_holds_an_entity_beside_a_value_of_one_of_its_names()
    {
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.N)).Index());
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Select(t => ValueTuple.Create(t, t.Item1 + 1)));
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Select(t => ValueTuple.Create(t.Item2 + 1, t)));
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Select(t => new { t, a = t.Item1 + 1 }));
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Select(t => new { t, Item1 = t.Item2 }).Where(p => p.Item1 > 4));
        Same((q, y) => q.Select(x => new { x.Id, x.V }).Select(t => new { t, Id = t.V }));
        Same((q, y) => q.Select(x => new { x.Id, x.V }).Select(t => new { t, Id = t.V }).Distinct().OrderBy(p => p.Id).ThenBy(p => p.t.Id));
        Same((q, y) => q.Select(x => new { x, Id = x.V }));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).OrderBy(p => p.Id).ThenBy(p => p.x.Id).Take(3).ToList());
        Same((q, y) => q.Select(x => new { x, Id = x.V }).GroupBy(p => p.Id).Select(g => new { g.Key, n = g.Sum(p => p.x.Id) }).OrderBy(p => p.Key));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Concat(q.Select(x => new { x, Id = x.K })).Select(p => p.Id));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Concat(q.Select(x => new { x, Id = x.K })));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Count(p => p.Id > 4));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Join(y, p => p.Id, k => k.Id, (p, k) => new { p.x.Id, k.Name, V = p.Id }));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).First(p => p.Id > 5));
        Same((q, y) => q.Select(x => new { x, Id = Own(x.V, x.K) }));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Select(p => new { p.x, p.Id, K = 1 }));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Select(p => new { p.x, p.Id, K = 1 }).Where(p => p.K == 1 && p.x.K == 2).Select(p => new { p.Id, A = p.x.Id }));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).DistinctBy(p => p.Id).Select(p => p.x.Id));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Chunk(3).Select(c => c.Length));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).Max(p => p.Id));
        Same((q, y) => q.Select(x => new { x, Id = x.V }).ToDictionary(p => p.x.Id, p => p.Id));
        Same((q, y) => y.Select(k => new { k, Id = q.Count(x => x.K == k.Id) }));
        Same((q, y) => y.Select(k => new { k, Id = q.Count(x => x.K == k.Id) }).Where(p => p.Id > 1).Select(p => p.k.Name));
        Same((q, y) => y.GroupJoin(q, k => k.Id, x => x.K, (k, xs) => new { k, Id = xs.Count() }));
        Same((q, y) => q.SelectMany(x => x.L, (x, t) => ValueTuple.Create(x, t)));
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Zip(y, (t, k) => ValueTuple.Create(k, t)));
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Join(y, t => t.Item1, k => k.Id, (t, k) => ValueTuple.Create(t, k.Name)));
        Same((q, y) => q.Select(x => ValueTuple.Create(x.Id, x.V)).Join(y, t => t.Item1, k => k.Id, (t, k) => new { t, k }));
        Same((q, y) => from t in q.Select(x => ValueTuple.Create(x.Id, x.V)) join u in q.Select(x => ValueTuple.Create(x.K, x.N)) on t.Item1 equals u.Item1 orderby t.Item2, u.Item2 select new { t, u });
    }
}
