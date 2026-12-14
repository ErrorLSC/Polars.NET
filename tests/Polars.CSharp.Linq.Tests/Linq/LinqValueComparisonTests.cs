using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// <c>Equals</c> and <c>CompareTo</c> of numbers, characters, dates and other single values, which the engine compares,
/// compared with LINQ to Objects.
/// </summary>
public class LinqValueComparisonTests
{
    private enum E { C = 0, A = 5, B = 2 }
    private record X(int Id, int K, string N, int V, double D, int? O, E E, char C, int[] L);
    private record Y(int Id, string Name);
    public static string Own(int a, int b) => $"{a}-{b}";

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

    /// <summary>NaN equals itself here, and comes before the numbers.</summary>
    [Fact]
    public void Values_are_compared_by_the_engine()
    {
        Same((q, y) => q.Select(x => new { x.Id, A = x.D.Equals(x.D), B = x.D.Equals(2.0), C = x.K.Equals(x.V), E = x.O.Equals(4), F = x.O.Equals(null), G = x.C.Equals('a'), H = x.K.Equals((object)1L), I = x.K.Equals((object)1) }));
        Same((q, y) => q.Select(x => new { x.Id, A = x.D.CompareTo(2.0), B = x.D.CompareTo(double.NaN), C = x.K.CompareTo(x.V), E = x.C.CompareTo('a'), F = ((byte)x.K).CompareTo((byte)x.V) }));
        Same((q, y) => q.Select(x => new { x.Id, A = object.Equals(x.O, x.V), B = object.Equals(x.O, null), C = object.Equals(x.N, "a"), D = object.Equals(x.D, double.NaN), E = object.Equals(x.K, (long)x.K) }));
        Same((q, y) => q.Where(x => !x.O.Equals(4)).Select(x => x.Id));
        Same((q, y) => q.Where(x => x.O.Equals(x.O)).Select(x => x.Id));
        Same((q, y) => q.Select(x => new { x.Id, A = x.E.Equals(E.A), B = object.Equals(x.E, E.A), C = x.E.CompareTo(E.B) }));
        Same((q, y) => q.Where(x => new DateTime(2024, 1, x.K).Equals(new DateTime(2024, 1, 2))).Select(x => new { x.Id, S = new DateTime(2024, 1, x.K).CompareTo(new DateTime(2024, 1, 2)), M = (x.V * 1.5m).CompareTo(4.5m), Q = (x.V * 1.5m).Equals(4.5m) }));
    }

    [Fact]
    public void The_other_value_may_be_of_a_row_around()
    {
        Same((q, y) => from a in q from b in q.Where(b => b.D.Equals(a.D)).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from a in q from b in q.Where(b => b.D.Equals(a.D) && b.Id > 0).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from a in q from b in q.Where(b => b.K.Equals(a.K)).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from a in q from b in q.Where(b => b.N.Equals(a.N)).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from a in q from b in q.Where(b => b.D.CompareTo(a.D) == 0).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from a in q from b in q.Where(b => Math.Max(b.K, a.K) == b.K).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
        Same((q, y) => from a in q from b in q.Where(b => (b.N + a.N).Contains("ab")).OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id });
    }

    [Fact]
    public void No_callback_compares_values()
    {
        using var rows = DataFrame.From<X>(Rows);
        var q = rows.AsQueryable<X>();
        Native(q.Where(x => x.D.Equals(2.0)));
        Native(q.Where(x => x.K.Equals(x.V)));
        Native(q.Where(x => x.O.Equals(4)));
        Native(q.Where(x => object.Equals(x.O, x.V)));
        Native(q.Where(x => x.K.CompareTo(x.V) > 0));
        Native(q.Where(x => x.D.CompareTo(2.0) > 0));

        static void Native<T>(IQueryable<T> query)
        {
            var plan = ((Kaminari.Samidare.IQueryExplainable)query).InspectPlan(true);
            Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasUdf, plan.FormatReport());
        }
    }

    /// <summary>A method of the user's own over the rows of both queries has no place to run.</summary>
    [Fact]
    public void A_callback_that_reads_a_row_around_is_refused()
    {
        var refusal = Assert.Throws<PolarsPushdownException>(() => InEngine((q, y) => from a in q from b in q.Where(b => Own(b.K, a.K) == "1-1").OrderBy(b => b.Id).Take(1) select new { A = a.Id, B = b.Id }));
        Assert.Contains("reads the row of a query around it", refusal.Message);
    }
}
