#nullable enable annotations
using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// <c>Contains</c> of a row a query reads (<c>g.Contains(x)</c>, <c>others.Contains(x)</c>) of a type equal by its values (a
/// record, an anonymous object, a tuple): an element whose members are the row's, nulls and NaNs equal as Equals has them. It
/// was refused. Members of a tuple or an anonymous object built in place are the values it is built of: a subquery over rows of
/// tuples read <c>ValueTuple.Create(z.Id, 3).Item1</c> as its own row's <c>Item1</c>, silently (2026-12-17).
/// </summary>
public class LinqRowContainsTests
{
    public record R(int Id, int K, string? N, int V, double D, int? O);
    public record Y(int Id, string Name);
    public class Plain(int id) { public int Id { get; } = id; }
    public record WithArray(int Id, int[] L);

    private static readonly R[] Rows =
    [
        new(1, 1, "a", 5, 1.5, null), new(2, 2, "b", 3, double.NaN, null), new(3, 1, "b", 5, 0.5, null), new(4, 3, "c", 9, 2, 7),
        new(5, 2, "b", 1, -1, 4), new(6, 1, null, 2, double.NaN, 2), new(7, 4, "d", 8, double.NaN, null), new(8, 4, "e", 8, 3, null),
    ];

    private static readonly Y[] Names = [new(1, "one"), new(2, "two"), new(3, "three"), new(4, "four"), new(5, "five")];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        ITuple t => $"({string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        _ => value.ToString(),
    };

    /// <summary>The query in the engine alone, without a callback, its result as LINQ to Objects gives it.</summary>
    private static void Native<T>(Func<IQueryable<R>, IQueryable<Y>, IQueryable<T>> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var rows = DataFrame.From<R>(Rows);
        using var names = DataFrame.From<Y>(Names);
        string expected = Text(query(Rows.AsQueryable(), Names.AsQueryable()).ToList());
        var inEngine = query(rows.AsQueryable<R>(), names.AsQueryable<Y>());
        Assert.True(expected == Text(inEngine.ToList()), $"{shape}\nexpected {expected}\nactual   {Text(inEngine.ToList())}");
        var plan = ((Kaminari.Samidare.IQueryExplainable)inEngine).InspectPlan(true);
        Assert.False(plan.IsFullFallback || plan.HasClientPredicates || plan.HasClientProjection || plan.HasUdf, $"{shape}\n{plan.FormatReport()}");
    }

    [Fact]
    public void Contains_of_a_row_finds_an_element_of_equal_members()
    {
        // A group's own row, and a row of another query beside each group.
        Native((q, y) => from g in q.GroupBy(x => x.K) from x in g where g.Contains(x) select x.Id);
        Native((q, y) => from g in q.GroupBy(x => x.K) from x in q where x.N == "b" && g.Contains(x) select new { g.Key, x.Id });
        Native((q, y) => from g in q.GroupBy(x => x.N) from x in q where x.K == 1 select new { g.Key, x.Id, In = g.Contains(x) });
        // Rows of another query; nulls and NaNs of a member are equal, as a record's Equals has them.
        Native((q, y) => q.Where(x => q.Where(z => z.V > 4).Contains(x)).Select(x => x.Id));
        Native((q, y) => q.Where(x => q.Where(z => z.O == null || double.IsNaN(z.D)).Contains(x)).Select(x => x.Id));
        // Anonymous objects and tuples, built in place.
        Native((q, y) => y.Where(z => q.Select(x => new { x.K, x.N }).Contains(new { K = z.Id, N = (string?)"b" })).Select(z => z.Name));
        Native((q, y) => y.Where(z => q.Select(x => ValueTuple.Create(x.K, x.V)).Contains(ValueTuple.Create(z.Id, 3))).Select(z => z.Name));
    }

    [Fact]
    public void Contains_of_a_row_equal_by_reference_or_of_an_array_stays_refused_with_the_way_around()
    {
        // The refusal says why and how to compare instead.
        Plain[] plain = [new(1), new(2)];
        using var frame = DataFrame.From<Plain>(plain);
        var byReference = Assert.Throws<PolarsPushdownException>(() => frame.AsQueryable<Plain>().Where(p => frame.AsQueryable<Plain>().Contains(p)).ToList());
        Assert.Contains("Plain equals another by reference", byReference.Message);
        Assert.Contains(".Any(e => e.Id == x.Id)", byReference.Message);
        WithArray[] arrays = [new(1, [1]), new(2, [])];
        using var withArrays = DataFrame.From<WithArray>(arrays);
        var ofArray = Assert.Throws<PolarsPushdownException>(() => withArrays.AsQueryable<WithArray>().Where(p => withArrays.AsQueryable<WithArray>().Contains(p)).ToList());
        Assert.Contains("compares its member L (Int32[])", ofArray.Message);
        // A lambda over a text's characters that reads another value of the row: the text's own test is suggested.
        using var rows = DataFrame.From<R>(Rows);
        var characters = Assert.Throws<PolarsPushdownException>(() => rows.AsQueryable<R>().Where(r => r.N!.Any(c => c == (char)('a' + r.K))).ToList());
        Assert.Contains("`s.Any(c => c == x.C)` is `s.Contains(x.C)`", characters.Message);
    }

    [Fact]
    public void A_member_of_a_tuple_or_object_built_in_place_is_its_value()
    {
        // Was always true: the subquery read Item1 of its own rows of tuples.
        Native((q, y) => y.Where(z => q.Select(x => ValueTuple.Create(x.K, x.V)).Any(t => t.Item1 == ValueTuple.Create(z.Id + 1, 3).Item1)).Select(z => z.Name));
        Native((q, y) => y.Where(z => q.Select(x => ValueTuple.Create(x.K, x.V)).Any(t => t.Item1 == ValueTuple.Create(z.Id, 3).Item1 && t.Item2 == ValueTuple.Create(z.Id, 3).Item2)).Select(z => z.Name));
        // Were refused.
        Native((q, y) => y.Where(z => ValueTuple.Create(z.Id, 3).Item1 == 2).Select(z => z.Name));
        Native((q, y) => y.Where(z => q.Select(x => new { x.K }).Any(t => t.K == new { K = z.Id + 1 }.K)).Select(z => z.Name));
    }

    /// <summary>A group beside the rows of another query reads them in its values (<c>g.Any(m => m.Id == x.Id)</c>). It was refused.</summary>
    [Fact]
    public void Values_of_a_group_beside_rows_of_another_query_read_them()
    {
        Native((q, y) => from g in q.GroupBy(x => x.K) from x in q where x.N == "b" && g.Any(m => m.Id == x.Id) select new { g.Key, x.Id });
        Native((q, y) => from g in q.GroupBy(x => x.K) from z in y select new { g.Key, z.Id, N = g.Count(m => m.V > z.Id) });
    }
}
