using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Shapes the step-chain fuzzer (Polars.NET.Linq.Fuzz, Steps.cs) found refused: rows that are records of entities, steps over groups
/// whose key is a tuple, groups beside their position, and groups made of rows chosen within groups. Compared with LINQ to Objects.
/// </summary>
public class LinqStepChainTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private record Y(int Id, string Name);
    private record Opt(int? A, string B);
    private record Side(X A, Y B);
    private record Two(X L, X R);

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

    private static IQueryable<Side> J(IQueryable<X> q, IQueryable<Y> y) => from x in q join k in y on x.V equals k.Id into ks from k in ks.DefaultIfEmpty() select new Side(x, k);

    [Fact]
    public void Rows_that_are_records_of_entities()
    {
        Same((q, y) => J(q, y));
        Same((q, y) => J(q, y).Where(p => p.B == null).Select(p => p.A.Id));
        Same((q, y) => J(q, y).Where(p => p.B != null).Select(p => p.B!.Name));
        Same((q, y) => J(q, y).OrderBy(p => p.B == null).ThenByDescending(p => p.A.Id).Select(p => new { p.A.Id, p.B }));
        Same((q, y) => J(q, y).GroupBy(p => p.B).Select(g => new { g.Key, N = g.Count() }));
        Same((q, y) => J(q, y).GroupBy(p => p.A.K).Select(g => new { g.Key, C = g.Count(p => p.B != null), F = g.OrderBy(p => p.A.Id).First().B }));
        Same((q, y) => J(q, y).DistinctBy(p => new { p.B, p.A.K }).Select(p => p.A.Id));
        Same((q, y) => from g in J(q, y).GroupBy(p => p.B) from a in g from b in g where a.A.Id < b.A.Id select new { g.Key, A = a.A.Id, B = b.A.Id });
        Same((q, y) => q.Join(y, x => x.V, k => k.Id, (x, k) => new Side(x, k)).OrderBy(p => p.A.Id).Select(p => p.A.Id));
        Same((q, y) => J(q, y).OrderByDescending(p => p.A.Id).Take(3));
        Same((q, y) => J(q, y).First(p => p.B == null).A.Id);
        Same((q, y) => J(q, y).Select(p => p.B).Where(b => b != null).Select(b => b!.Name));
        Same((q, y) => q.RightJoin(y, x => x.V, k => k.Id, (x, k) => new Side(x!, k)).OrderBy(p => p.B!.Id).Select(p => new { M = p.A == null, p.B }));
        Same((q, y) => from a in q from b in q where a.Id < b.Id select new Two(a, b) into t where t.L.K == t.R.K select new { t.L.Id, R = t.R.Id });
    }

    [Fact]
    public void Steps_over_groups_of_a_tuple()
    {
        Same((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).Where((g, i) => i % 2 == 0).Select(g => new { g.Key, S = g.Sum(x => x.Id) }));
        Same((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).TakeWhile(g => g.Count() < 3).Select(g => g.Key));
        Same((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).Reverse().Select(g => new { g.Key, N = g.Max(x => x.Id) }));
        Same((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).OrderBy(g => g.Min(x => x.Id)).Skip(1).Take(2).Select(g => g.Key));
        Same((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).Select((g, i) => new { i, g.Key, N = g.Count() }));
        Same((q, y) => q.GroupBy(x => ValueTuple.Create(x.K, x.N)).Select(g => new { g.Key, N = g.Count() }).Distinct());
    }

    [Fact]
    public void Groups_beside_their_position()
    {
        Same((q, y) => q.GroupBy(x => x.K).Index().Select(p => new { p.Index, N = p.Item.Count() }));
        Same((q, y) => q.GroupBy(x => new { x.K, x.N }).OrderByDescending(g => g.Count()).Index().Select(p => new { p.Index, p.Item.Key, M = p.Item.Max(x => x.V) }));
    }

    [Fact]
    public void Groups_of_rows_chosen_within_groups()
    {
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where x.Id == g.Max(z => z.Id) select x).GroupBy(x => x.E));
        Same((q, y) => (from g in q.GroupBy(x => x.K) from x in g where !g.Any(z => z.V > x.V) select x).GroupBy(x => x.N, x => x.Id));
        Same((q, y) => from g in q.GroupBy(x => x.K) from x in g where x.V == g.Max(z => z.V) group x by x.N);
    }

    /// <summary>
    /// The same row type with a nested field of another type: the second was read with the width the first was, values of other
    /// rows and of other memory.
    /// </summary>
    [Fact]
    public void Nested_fields_of_two_types_are_each_read_as_their_own()
    {
        for (int i = 0; i < 3; i++)
        {
            Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, P = g.Key > 1 ? new Y(g.Count(), "m") : null }).Select((x, i) => new { x.Key, P = x.P ?? new Y(i, "new") }).Select(p => new { p, M = q.Where(z => z.K == p.Key).Sum(z => z.V) }));
            Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, P = g.Key > 1 ? new Y(g.Key, "m") : null }).Select((x, i) => new { x.Key, P = x.P ?? new Y(i, "new") }).Select(p => new { p, M = q.Where(z => z.K == p.Key).Sum(z => z.V) }));
        }
    }

    /// <summary>A count in an object is the integer its member is: objects of both queries are compared.</summary>
    [Fact]
    public void Counts_in_objects_compare_with_other_integers()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { P = new Y(g.Count(), "m") }).Intersect(q.Select(x => new { P = new Y(x.K, "m") })));
        Same((q, y) => q.Select(x => new { P = new Y(x.K, "m") }).Except(q.GroupBy(x => x.K).Select(g => new { P = new Y(g.Count(), "m") })));
        Same((q, y) => q.Select(x => new { P = new Y(q.Count(z => z.K == x.K), "m") }).Union(q.Select(x => new { P = new Y(x.V, "m") })));
    }

    [Fact]
    public void Cast_rows_have_a_default()
    {
        Same((q, y) => q.Where(x => x.V > 1000).Cast<X>().Select(x => x.D).FirstOrDefault());
        Same((q, y) => q.Where(x => x.V > 1000).Cast<X>().Select(x => x.Id).ElementAtOrDefault(0));
        Same((q, y) => q.Where(x => x.V > 1000).Cast<X>().Select(x => x.Id).LastOrDefault());
        Same((q, y) => q.Where(x => x.V > 1000).Cast<X>().FirstOrDefault());
    }

    /// <summary>The digits after the point of both sides are kept: those of the first alone rounded the others.</summary>
    [Fact]
    public void Decimals_of_two_scales_in_one_sequence()
    {
        Same((q, y) => q.Select(x => x.K * 1.5m).Prepend(3m).Select(v => v == 1.5m));
        Same((q, y) => q.Select(x => x.K * 1.5m).Append(3.25m).Count(v => v > 3.1m));
        Same((q, y) => y.Select(k => 2m).Union(q.Select(x => x.K * 1.5m)).Select(v => v * 4 == 6));
        // A product of the union's values keeps the places of the side with more (1.25: 2, times 0.5: 3).
        Same((q, y) => y.Select(k => 2.5m).Union(q.Select(x => x.K * 1.25m)).Select(v => (int)(v * 0.5m * 1000)));
        // The same for a field of an object and an element of a list.
        Same((q, y) => q.Select(x => new { P = new { A = x.K > 1 ? 2.5m : 3.5m } }).Concat(q.Select(x => new { P = new { A = x.K * 1.25m } })).Select(r => (int)(r.P.A * 0.5m * 1000)));
        Same((q, y) => q.GroupBy(x => x.K).Select(g => new { g.Key, L = g.Select(x => x.K > 1 ? 2.5m : 3.5m).ToList() })
            .Concat(q.GroupBy(x => x.K).Select(g => new { g.Key, L = g.Select(x => x.K * 1.25m).ToList() })).Select(r => (int)(r.L.Max() * 0.5m * 1000)));
        Same((q, y) => y.Select(k => new { A = 2m }).Concat(q.Select(x => new { A = x.K * 1.25m })).Select(p => (int)(p.A * 100)));
        Same((q, y) => q.Select(x => x.K * 1.5m).Prepend(3m).Except(q.Select(x => x.K * 1.5m)).Count());
    }

    /// <summary>The same for the fields of an object and the elements of a list.</summary>
    [Fact]
    public void Decimals_of_two_scales_within_objects_and_lists()
    {
        Same((q, y) => q.Select(x => new { P = new { x.K, A = x.K > 1 ? 2m : 3m } }).Concat(q.Select(x => new { P = new { x.K, A = x.K * 1.25m } })).Select(r => (int)(r.P.A * 100)));
        Same((q, y) => q.Select(x => new { P = x.K > 1 ? new { x.K, A = x.K > 1 ? 2m : 3m } : null }).Concat(q.Select(x => new { P = x.K > 1 ? null : new { x.K, A = x.K * 1.25m } })).Select(r => r.P == null ? -1 : (int)(r.P.A * 100)));
        Same((q, y) => (int)(100 * q.GroupBy(x => x.K).Select(g => new { g.Key, L = g.Select(x => x.K > 1 ? 2m : 3m).ToList() })
            .Concat(q.GroupBy(x => x.K).Select(g => new { g.Key, L = g.Select(x => x.K * 1.25m).ToList() })).AsEnumerable().Sum(r => r.L.Sum())));
    }

    /// <summary>A value with too many digits for the scale of the other side is an error: a null would pass for data.</summary>
    [Fact]
    public void A_decimal_the_common_scale_cannot_hold_is_an_error()
    {
        using var df = DataFrame.From<X>(Rows);
        var error = Assert.ThrowsAny<Exception>(() => df.AsQueryable<X>().Select(x => new { A = (decimal?)(x.K > 1 ? 12345678901234567890123m : 3m) })
            .Concat(df.AsQueryable<X>().Select(x => new { A = (decimal?)(x.K * 1.25m) })).ToList());
        Assert.Contains("12345678901234567890123", error.Message);
    }

    /// <summary>Equal decimals are equal keys, whatever their scales: alone, beside another key and within an object.</summary>
    [Fact]
    public void Decimals_of_two_scales_as_keys()
    {
        Same((q, y) => q.Select(x => new { x.Id, A = x.K > 1 ? 2.5m : 3m }).Join(q.Select(x => new { x.Id, A = x.K * 1.25m }), l => l.A, r => r.A, (l, r) => new { l.Id, R = r.Id }).OrderBy(p => p.Id).ThenBy(p => p.R));
        Same((q, y) => (from l in q.Select(x => new { x.Id, A = x.K > 1 ? 2.5m : 3m }) join r in q.Select(x => new { x.Id, A = x.K * 1.25m }) on l.A equals r.A into rs from r in rs.DefaultIfEmpty() select new { l.Id, A = (int)(l.A * 100), R = r == null ? -1 : (int)(r.A * 100) }).OrderBy(p => p.Id));
        Same((q, y) => q.Select(x => new { x.Id, x.K, A = x.K > 1 ? 2.5m : 3m }).Join(q.Select(x => new { x.Id, x.K, A = x.K * 1.25m }), l => new { l.K, l.A }, r => new { r.K, r.A }, (l, r) => new { l.Id, R = r.Id }).OrderBy(p => p.Id).ThenBy(p => p.R));
        Same((q, y) => q.Select(x => new { P = new { x.K, A = x.K > 1 ? 2.5m : 3m } }).Intersect(q.Select(x => new { P = new { x.K, A = x.K * 1.25m } })).Select(r => r.P.K));
        Same((q, y) => q.Select(x => x.K > 1 ? 2.5m : 3m).Except(q.Select(x => x.K * 1.25m)).Select(v => (int)v));
        Same((q, y) => q.Select(x => x.K > 1 ? 2.5m : 3m).Where(v => q.Select(x => x.K * 1.25m).Contains(v)).Count());
    }

    /// <summary>
    /// The engine does not make these values: the query does, from the rows. What is asked of them is LINQ's own answer, with
    /// nulls, NaN, infinities, an overflow, text, and no rows at all.
    /// </summary>
    [Fact]
    public void Terminals_over_values_made_on_the_client()
    {
        All(x => new TimeOnly(x.K, 5).AddMinutes(x.K * 400), new TimeOnly(1, 5));
        All(x => x.K == 1 ? (int?)null : new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour, 7);
        All(x => x.K == 3 ? double.NaN : -new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour * 1.0, double.NaN);
        All(x => new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour >= 0 ? double.NegativeInfinity : 0, 0);

        Same((q, y) => q.Select(x => x.K == 1 ? (int?)null : new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour).Sum());
        Same((q, y) => q.Select(x => x.K == 1 ? (int?)null : new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour).Average());
        Same((q, y) => q.Select(x => new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour).Average());
        Same((q, y) => q.Where(x => x.V > 1000).Select(x => x.K == 1 ? (int?)null : new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour).Sum());
        Same((q, y) => q.Select(x => (x.K == 1 ? "B" : x.K == 2 ? "a" : "_") + new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour).Select(t => t).Max() == "a14");

        using var df = DataFrame.From<X>(Rows);
        Assert.Throws<OverflowException>(() => df.AsQueryable<X>().Select(x => int.MaxValue - new TimeOnly(x.K, 5).AddMinutes(x.K * 400).Hour).Sum());

        static void All<V>(System.Linq.Expressions.Expression<Func<X, V>> made, V value)
        {
            Same((q, y) => q.Select(made).Min());
            Same((q, y) => q.Select(made).Max());
            Same((q, y) => q.Min(made));
            Same((q, y) => q.Select(made).Contains(value));
            Same((q, y) => q.Where(x => x.V > 1000).Select(made).FirstOrDefault());
            Same((q, y) => q.Where(x => x.V > 1000).Select(made).LastOrDefault());
            Same((q, y) => q.Select(made).SequenceEqual(q.Select(made)));
        }
    }

    /// <summary>The day of a date is stored as any other enum: beside constants of the type, and by its name in text.</summary>
    [Fact]
    public void Days_of_the_week_beside_constants()
    {
        Same((q, y) => q.Select(x => new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek).Append(DayOfWeek.Friday));
        Same((q, y) => q.Select(x => new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek).Prepend(DayOfWeek.Friday).Min());
        Same((q, y) => q.Where(x => x.V > 1000).Select(x => new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek).DefaultIfEmpty(DayOfWeek.Friday));
        Same((q, y) => q.Select(x => $"{new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek}!"));
        Same((q, y) => q.Where(x => new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek > DayOfWeek.Monday));
        Same((q, y) => q.Select(x => ((int)new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek + 6) % 7));
        Same((q, y) => q.GroupBy(x => new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek).Select(g => new { g.Key, N = g.Count() }));
        Same((q, y) => q.OrderByDescending(x => new DateTime(2024, 1, 5).AddDays(x.K).DayOfWeek).ThenBy(x => x.Id));
    }

    /// <summary>The list of the first row of each group: the rows of each group were taken for its elements, and the query failed.</summary>
    [Fact]
    public void A_list_of_the_first_row_of_each_group()
    {
        Same((q, y) => q.GroupBy(x => x.K).Select(g => g.First()).SelectMany(x => x.L, (x, n) => new { x.K, n }));
        Same((q, y) => q.GroupBy(x => x.N).Select(g => g.OrderBy(x => x.Id).Last()).SelectMany(x => x.L.Where(n => n > 1), (x, n) => new { x.Id, n }));
    }
}
