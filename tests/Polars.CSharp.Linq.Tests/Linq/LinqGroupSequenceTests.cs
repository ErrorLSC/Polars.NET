using System.Collections;
using System.Runtime.CompilerServices;
using Kaminari.Samidare;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// What a query makes of the elements of a group beyond the engine's own operators, keys that are entities, the rows of each
/// group beside values of the whole group, and the numbered rows and counted keys of a query, compared with LINQ to Objects.
/// </summary>
public class LinqGroupSequenceTests
{
    private record Row(int Id, int Kind, string Name, int Value, double Real, int? Opt, int[] Tags);
    private record Kind(int Id, string Name);

    private static readonly Row[] Rows =
    [
        new(1, 1, "a", 5, 1.5, null, [1, 2]), new(2, 2, "b", 3, double.NaN, null, []), new(3, 1, "b", 5, 0.5, null, [3]), new(4, 3, "c", 9, 2, 7, [4, 4]),
        new(5, 2, "b", 1, -1, 4, [5]), new(6, 1, "a", 2, double.NaN, 2, [1]), new(7, 4, "d", 8, double.NaN, null, []), new(8, 4, "e", 8, double.NaN, null, [9, 8, 7]),
    ];

    private static readonly Kind[] Kinds = [new(1, "one"), new(2, "two"), new(3, "three"), new(4, "four")];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        ITuple t => $"({string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        Row r => $"Row{r.Id}",
        _ when value.GetType().Name.Contains("AnonymousType") => $"{{{string.Join(",", value.GetType().GetProperties().Select(p => Text(p.GetValue(value))))}}}",
        _ => value.ToString(),
    };

    private static void Same(Func<IQueryable<Row>, IQueryable<Kind>, object> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var rows = DataFrame.From<Row>(Rows);
        using var kinds = DataFrame.From<Kind>(Kinds);
        string expected = Text(query(Rows.AsQueryable(), Kinds.AsQueryable())), actual = Text(query(rows.AsQueryable<Row>(), kinds.AsQueryable<Kind>()));
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    /// <summary><see cref="Same"/>, and the engine computes it without a callback.</summary>
    private static void Native<T>(Func<IQueryable<Row>, IQueryable<T>> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        Same((q, _) => query(q), shape);
        using var rows = DataFrame.From<Row>(Rows);
        var plan = ((IQueryExplainable)query(rows.AsQueryable<Row>())).InspectPlan(true);
        Assert.False(plan.HasUdf || plan.IsFullFallback, $"{shape}\n{plan.NativePlan}");
    }

    private static void Refused(Func<IQueryable<Row>, object> query)
    {
        using var rows = DataFrame.From<Row>(Rows);
        Assert.Throws<PolarsPushdownException>(() => Text(query(rows.AsQueryable<Row>())));
    }

    /// <summary>A sequence a callback gives was taken for many elements: its Count() was 1, silently.</summary>
    [Fact]
    public void A_sequence_made_of_a_group_has_its_elements()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, Sum = g.SelectMany(x => x.Tags).Sum(), All = g.SelectMany(x => x.Tags).ToList() }));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Distinct().Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Id > 2).SelectMany(x => x.Tags, (x, t) => x.Id * t).Where(v => v > 4).Sum()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).OrderBy(t => t).FirstOrDefault()));
        Same((q, _) => q.GroupBy(x => x.Kind).Where(g => g.SelectMany(x => x.Tags).Count() > 2).OrderBy(g => g.Key).Select(g => g.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.CountBy(x => x.Name).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.CountBy(x => x.Name).ToList()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.AggregateBy(x => x.Name, 0, (sum, x) => sum + x.Value).Max(p => p.Value)));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Chunk(2).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Append(null).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Index().Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.ToLookup(x => x.Name).Count));
    }

    /// <summary>
    /// <c>Math.Max</c> and <c>Math.Min</c> of a group's values were taken for the reductions of that name where the selection
    /// also held an aggregate of filtered rows (<c>g.Where(..).Sum(..)</c>, no <c>OrderBy</c> after the grouping): a callback
    /// of the whole group. The generic-math statics (<c>int.Max</c>) were a callback there too.
    /// </summary>
    [Fact]
    public void Math_of_a_groups_values_beside_a_filtered_aggregate_is_the_engines()
    {
        Native(q => from x in q group x by x.Kind into g select new { g.Key, M = g.Where(x => x.Id > 2).Sum(x => x.Value) + Math.Max(5 - g.Max(x => x.Value), 0) });
        Native(q => from x in q group x by x.Kind into g select new { g.Key, M = g.Where(x => x.Id > 2).Count() + Math.Min(5 - g.Max(x => x.Value), 0) });
        Native(q => from x in q group x by x.Kind into g select new { g.Key, M = Math.Max(g.Where(x => x.Id > 2).Count(), g.Count(x => x.Value > 4)) });
        Native(q => from x in q group x by x.Kind into g select new { g.Key, M = g.Where(x => x.Id > 2).Sum(x => x.Value) + MathF.Max((float)g.Max(x => x.Value), 6f) });
        Native(q => from x in q group x by x.Kind into g select new { g.Key, M = g.Where(x => x.Id > 2).Count() + int.Max(5 - g.Max(x => x.Value), 0) + double.Min(g.Average(x => x.Value), 4) });
        Native(q => q.GroupBy(x => x.Kind, (k, g) => new { k, M = g.Where(x => x.Id > 2).Sum(x => x.Value) + Math.Max(5 - g.Max(x => x.Value), 0) }));
        Native(q => q.GroupBy(x => x.Kind).Where(g => g.Where(x => x.Id > 2).Count() + Math.Max(5 - g.Max(x => x.Value), 0) > 1).Select(g => g.Key));
    }

    /// <summary>The elements of the lists a group's rows hold were computed by a callback of every row of the group, as objects.</summary>
    [Fact]
    public void The_elements_of_a_groups_lists_are_the_engines()
    {
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, Sum = g.SelectMany(x => x.Tags).Sum(), N = g.SelectMany(x => x.Tags).Count(), L = g.SelectMany(x => x.Tags).LongCount() }));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { Min = g.SelectMany(x => x.Tags).Min(), Max = g.SelectMany(x => x.Tags).Max(), Mean = g.SelectMany(x => x.Tags).Average() }));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).ToList()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Distinct().Count()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Where(t => t > 2).Select(t => t * 10).Sum()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Count(t => t % 2 == 0)));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Any(t => t > 4)));
        // Steps over the rows first: the lists of the rows they leave, in their order.
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Id > 2).SelectMany(x => x.Tags).ToList()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.OrderByDescending(x => x.Id).SelectMany(x => x.Tags).ToList()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.OrderByDescending(x => x.Id).Take(1).SelectMany(x => x.Tags).ToList()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).OrderByDescending(t => t).First()));
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Skip(1).FirstOrDefault()));
        Native(q => q.GroupBy(x => x.Kind).Where(g => g.SelectMany(x => x.Tags).Count() > 2).OrderBy(g => g.Key).Select(g => g.Key));
        // No element: the count is 0, a default is the default, and First throws as LINQ does.
        Native(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { N = g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).Count(), D = g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).FirstOrDefault() }));
        using var rows = DataFrame.From<Row>(Rows);
        Assert.Throws<InvalidOperationException>(() => rows.AsQueryable<Row>().GroupBy(x => x.Kind).Select(g => g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).First()).ToList());
        // A string's characters are not a list column: computed of the elements, as .NET counts them (UTF-16).
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Name).Count()));
        using var words = DataFrame.From<Row>([new(1, 1, "a\U0001F600", 0, 0, null, []), new(2, 1, "é", 0, 0, null, [])]);
        Assert.Equal([4], words.AsQueryable<Row>().GroupBy(x => x.Kind).Select(g => g.SelectMany(x => x.Name).Count()).ToList());
    }

    /// <summary>Collections that are no list column (computed, characters, bytes) are computed of the elements, as before.</summary>
    [Fact]
    public void Collections_that_are_no_list_column_are_computed_of_the_elements()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Name.ToCharArray()).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Name.Where(char.IsLetter)).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => Enumerable.Repeat(x.Value, 2)).Sum()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => new[] { x.Id, x.Value }).Max()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags.Select(t => t * 2)).Sum()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Name.ToCharArray()).ToList()));
    }

    /// <summary>Aggregates of no element: as LINQ, also where every list of a group is empty.</summary>
    [Fact]
    public void Aggregates_of_a_groups_empty_lists_are_linqs()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).Select(t => (int?)t).Max()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).Select(t => (double?)t).Average()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).DefaultIfEmpty(-1).Min()));
        using var rows = DataFrame.From<Row>(Rows);
        var groups = rows.AsQueryable<Row>().GroupBy(x => x.Kind);
        Assert.Throws<InvalidOperationException>(() => groups.Select(g => g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).Max()).ToList());
        // A row of the group read in the selection (`x.Id`) is no element of an outer join: the failure names the member.
        var empty = Assert.Throws<InvalidOperationException>(() => groups.Select(g => new { g.Key, M = g.Where(x => x.Id < 0).SelectMany(x => x.Tags).Max() }).ToList());
        Assert.DoesNotContain("outer join", empty.Message);
        Assert.Contains("'M'", empty.Message);
        Assert.Throws<InvalidOperationException>(() => groups.Select(g => g.Where(x => x.Tags.Length == 0).SelectMany(x => x.Tags).Average()).ToList());
        // As today without SelectMany.
        Assert.Throws<InvalidOperationException>(() => groups.Select(g => g.Where(x => x.Id < 0).Max(x => x.Value)).ToList());
    }

    private record Basket(int Id, int Kind, decimal[] Prices);

    /// <summary>A null list holds no element, as in a <c>SelectMany</c> over the rows of a query (LINQ to Objects throws).</summary>
    [Fact]
    public void A_null_list_of_a_group_holds_no_element()
    {
        using var baskets = DataFrame.From<Basket>([new(1, 1, [1.5m, 2.25m]), new(2, 1, null), new(3, 2, null), new(4, 2, []), new(5, 3, [7m])]);
        var sums = baskets.AsQueryable<Basket>().GroupBy(x => x.Kind).OrderBy(g => g.Key)
            .Select(g => new { g.Key, Sum = g.SelectMany(x => x.Prices).Sum(), N = g.SelectMany(x => x.Prices).Count() }).ToList();
        Assert.Equal([(1, 3.75m, 2), (2, 0m, 0), (3, 7m, 1)], sums.Select(s => (s.Key, s.Sum, s.N)));
        // A method of the user's own has the elements, none where every list of the group is null or empty.
        var sizes = baskets.AsQueryable<Basket>().GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Size(g.SelectMany(x => x.Prices))).ToList();
        Assert.Equal([102, 100, 101], sizes);
    }

    private static int Size(IEnumerable<decimal> values) => values.Count() + 100;

    private record Counters(int Kind, long[] Values);

    /// <summary>A sum of the elements is checked as LINQ's: it overflows, not wraps.</summary>
    [Fact]
    public void A_sum_of_a_groups_list_elements_is_checked()
    {
        using var counters = DataFrame.From<Counters>([new(1, [long.MaxValue - 1]), new(1, [1, 1]), new(2, [3])]);
        Assert.Throws<OverflowException>(() => counters.AsQueryable<Counters>().GroupBy(x => x.Kind).Select(g => g.SelectMany(x => x.Values).Sum()).ToList());
    }

    private record Bag(int Id, int Kind, int[] Ints, int?[] Opts, long[] Longs, double[] Reals, long?[] Wide = null);

    private static readonly Bag[] Bags =
    [
        new(1, 1, [3, 1], [1, null, 3], [long.MaxValue, -2], [0.5, 1.25]), new(2, 1, [], [null, null], [long.MaxValue - 5, 3], []),
        new(3, 2, [7], [], [], [2.5]), new(4, 3, [-2, 9], [int.MaxValue, -5], [long.MinValue, 7], [-1, double.NaN]),
        new(5, 3, [4], [-int.MaxValue], [long.MaxValue - 9], [0.25], [long.MaxValue, null]), new(6, 4, [0], [null], [1], [1e300, 1e300], [null, -1]),
    ];

    /// <summary>
    /// Sums, counts and extremes of the elements of a group's lists of numbers that are never null are each row's list
    /// summed, measured or reduced, then the rows: the widened sums of int and long as wide as LINQ's, Max skipping NaN as
    /// LINQ's does.
    /// </summary>
    [Fact]
    public void Reductions_of_a_groups_lists_of_numbers_are_linqs()
    {
        using var frame = DataFrame.From<Bag>(Bags);
        var q = frame.AsQueryable<Bag>();
        var expected = Bags.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Text(new
        {
            g.Key,
            Sum = g.SelectMany(x => x.Ints).Sum(),
            Count = g.SelectMany(x => x.Ints).Count(),
            LongCount = g.SelectMany(x => x.Longs).LongCount(),
            Longs = g.Where(x => x.Id != 2).SelectMany(x => x.Longs).Sum(),
            Reals = g.SelectMany(x => x.Reals).Sum(),
            Max = g.SelectMany(x => x.Ints).Max(),
            Min = g.SelectMany(x => x.Ints).Min(),
            MaxReal = g.SelectMany(x => x.Reals).Max(),
            Some = g.Where(x => x.Id > 2).SelectMany(x => x.Ints).Count(),
            Any = g.SelectMany(x => x.Reals).Any(),
        }));
        var query = q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new
        {
            g.Key,
            Sum = g.SelectMany(x => x.Ints).Sum(),
            Count = g.SelectMany(x => x.Ints).Count(),
            LongCount = g.SelectMany(x => x.Longs).LongCount(),
            Longs = g.Where(x => x.Id != 2).SelectMany(x => x.Longs).Sum(),
            Reals = g.SelectMany(x => x.Reals).Sum(),
            Max = g.SelectMany(x => x.Ints).Max(),
            Min = g.SelectMany(x => x.Ints).Min(),
            MaxReal = g.SelectMany(x => x.Reals).Max(),
            Some = g.Where(x => x.Id > 2).SelectMany(x => x.Ints).Count(),
            Any = g.SelectMany(x => x.Reals).Any(),
        });
        Assert.Equal(expected, query.ToList().Select(Text));
        // The lists are reduced where they are, never spread into the group's values first.
        Assert.DoesNotContain("explode", query.Explain());
        // Kind 1's longs add up to about twice long.MaxValue.
        Assert.Throws<OverflowException>(() => q.GroupBy(x => x.Kind).Select(g => g.SelectMany(x => x.Longs).Sum()).ToList());
    }

    /// <summary>
    /// Over lists that hold nulls, and for the Min of floating values (NaN as soon as one is, where the engine's min of a list
    /// skips it), the elements are a group's values first; their counts are still the lists' lengths.
    /// </summary>
    [Fact]
    public void Reductions_of_a_groups_lists_with_nulls_or_nan_are_linqs()
    {
        using var frame = DataFrame.From<Bag>(Bags);
        var q = frame.AsQueryable<Bag>();
        var expected = Bags.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Text(new
        {
            g.Key,
            Sum = g.SelectMany(x => x.Opts).Sum(),
            Max = g.SelectMany(x => x.Opts).Max(),
            Min = g.SelectMany(x => x.Opts).Min(),
            MinReal = g.SelectMany(x => x.Reals).DefaultIfEmpty(-9).Min(),
            Wide = g.SelectMany(x => x.Wide ?? []).Sum(),
        }));
        var query = q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new
        {
            g.Key,
            Sum = g.SelectMany(x => x.Opts).Sum(),
            Max = g.SelectMany(x => x.Opts).Max(),
            Min = g.SelectMany(x => x.Opts).Min(),
            MinReal = g.SelectMany(x => x.Reals).DefaultIfEmpty(-9).Min(),
            Wide = g.SelectMany(x => x.Wide).Sum(),
        });
        Assert.Equal(expected, query.ToList().Select(Text));
        var groups = q.GroupBy(x => x.Kind);
        Assert.Contains("explode", groups.Select(g => g.SelectMany(x => x.Opts).Sum()).Explain());
        Assert.Contains("explode", groups.Select(g => g.SelectMany(x => x.Opts).Max()).Explain());
        Assert.Contains("explode", groups.Select(g => g.SelectMany(x => x.Opts).Min()).Explain());
        Assert.Contains("explode", groups.Select(g => g.SelectMany(x => x.Reals).Min()).Explain());
        Assert.Contains("explode", groups.Select(g => g.SelectMany(x => x.Wide).Sum()).Explain());
        var counts = q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, N = g.SelectMany(x => x.Opts).Count(), Some = g.Where(x => x.Id > 2).SelectMany(x => x.Opts).Count() });
        Assert.Equal(Bags.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => (g.Key, g.SelectMany(x => x.Opts).Count(), g.Where(x => x.Id > 2).SelectMany(x => x.Opts).Count())),
            counts.ToList().Select(c => (c.Key, c.N, c.Some)));
        Assert.DoesNotContain("explode", counts.Explain());
    }

    [Fact]
    public void What_the_engine_has_no_expression_for_is_computed_of_the_elements()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Count(x => x.Value > g.Average(y => y.Value))));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, Top = g.Count(x => x.Value == g.Max(y => y.Value)), Sum = g.Sum(x => x.Value) }));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Id > 5).Select(x => x.Value).DefaultIfEmpty(-1).Max()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.GroupBy(x => x.Name).Max(h => h.Count())));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Select(x => x.Value).Concat(new[] { 1, 2 }).Sum()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Select(x => x.Name).Except(new[] { "a" }).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Join(g, a => a.Name, b => b.Name, (a, b) => a.Id).Count()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Zip(g.Skip(1), (a, b) => b.Value - a.Value).Sum()));
    }

    /// <summary>A pair or an inner group has a key too, which was taken for the group's.</summary>
    [Fact]
    public void The_key_of_something_else_is_not_the_groups()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.CountBy(x => x.Value).First().Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.GroupBy(x => x.Value).First().Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.GroupBy(x => x.Value).Select(h => h.Key).Sum()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.CountBy(x => x.Value).Max(p => p.Key) + g.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.CountBy(x => x.Value).Max(p => p.Key)).ThenBy(g => g.Key).Select(g => g.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).Where(g => g.CountBy(x => x.Value).First().Key == 5).Select(g => g.Key));
    }

    /// <summary>An order the fold of the grouping does not translate was left out, silently.</summary>
    [Fact]
    public void Groups_keep_every_order()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderByDescending(g => Weight(g.Key)).Select(g => new { g.Key, N = g.Count() }));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key % 2).ThenBy(g => Weight(g.Key)).Select(g => g.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Where((x, i) => i > 0).Sum(x => x.Value)).ThenBy(g => g.Key).Select(g => g.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Zip(g, (a, b) => a.Value * b.Value).Max()).Select(g => new { g.Key, Sum = g.Sum(x => x.Value) }));
    }

    private static int Weight(int key) => key * 7 % 5;

    /// <summary>A callback has the elements, not the key: 0 was read for it.</summary>
    [Fact]
    public void A_callback_does_not_make_up_the_key()
    {
        Refused(q => q.GroupBy(x => x.Kind).Select(g => g.GroupBy(x => x.Name).Count(h => h.Count() > g.Key)));
        using var rows = DataFrame.From<Row>(Rows);
        Assert.Contains("cannot read its Key", Assert.ThrowsAny<Exception>(() => rows.AsQueryable<Row>().GroupBy(x => x.Kind).Select(g => KeyOf(g)).ToList()).ToString());
    }

    private static int KeyOf(IGrouping<int, Row> group) => group.Key;

    [Fact]
    public void MinBy_and_MaxBy_pass_over_nulls_only_where_there_are_others()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.MinBy(x => x.Opt).Id));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.MaxBy(x => x.Opt)));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, g.MaxBy(x => x.Opt).Name }));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Where(x => x.Id > 4).MinBy(x => x.Opt) == null));
        // NaN is the least of numbers.
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.MinBy(x => x.Real).Id));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.MaxBy(x => x.Real).Id));
    }

    [Fact]
    public void An_entity_is_a_key()
    {
        Same((q, r) => from x in q join k in r on x.Kind equals k.Id group x by k into g orderby g.Key.Id select new { g.Key, N = g.Count() });
        Same((q, r) => from x in q join k in r on x.Kind equals k.Id group x by k into g orderby g.Key.Name select new { g.Key.Name, Max = g.Max(x => x.Value) });
        Same((q, r) => from x in q join k in r on x.Kind equals k.Id group x by k into g where g.Key.Id > 1 orderby g.Key.Id select g.Key);
        Same((q, r) => from x in q from k in r where k.Id == x.Kind group x by k into g orderby g.Key.Id select new { g.Key.Name, N = g.Count() });
        Same((q, r) => (from x in q join k in r on x.Kind equals k.Id group x by k).Count());
        Same((_, r) => r.GroupBy(k => k).OrderBy(g => g.Key.Id).Select(g => new { g.Key.Name, N = g.Count() }));
    }

    [Fact]
    public void The_rows_of_each_group_beside_its_key_and_aggregates()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g.Select(x => new { g.Key, x.Id })).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g.Select(x => new { x.Id, Sum = g.Sum(y => y.Value) })).OrderBy(p => p.Id));
        Same((q, _) => (from g in q.GroupBy(x => x.Kind) from x in g select new { g.Key, x.Id, N = g.Count() }).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g.Where(x => x.Value == g.Max(y => y.Value))).OrderBy(x => x.Id));
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g.Where(x => x.Value > g.Key)).OrderBy(x => x.Id));
        // The aggregate is of the whole group, not of the rows taken.
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g.Where(x => x.Value >= g.Average(y => y.Value)).OrderByDescending(x => x.Value).Take(1).Select(x => new { x.Id, N = g.Count() })).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => new { x.Kind, x.Name }).SelectMany(g => g.Select(x => new { g.Key.Name, x.Id, Share = 100 * x.Value / g.Sum(y => y.Value) })).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => x.Kind).Where(g => g.Count() > 1).SelectMany(g => g.Select(x => new { x.Id, N = g.Count() })).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g, (g, x) => x.Value - g.Min(y => y.Value)).OrderBy(v => v));
    }

    /// <summary>The rows have their own columns, not those that chose them.</summary>
    [Fact]
    public void Rows_chosen_by_an_aggregate_are_rows()
    {
        using var rows = DataFrame.From<Row>(Rows);
        using var chosen = rows.AsQueryable<Row>().GroupBy(x => x.Kind).SelectMany(g => g.Where(x => x.Value == g.Max(y => y.Value))).ToDataFrame();
        Assert.Equal(rows.Columns, chosen.Columns);
    }

    [Fact]
    public void Steps_after_Index()
    {
        Same((q, _) => q.Index());
        Same((q, _) => q.Index().Where(p => p.Index > 2).Select(p => p.Item.Id));
        Same((q, _) => q.Index().Select(p => new { p.Index, p.Item.Name }));
        Same((q, _) => q.OrderByDescending(x => x.Id).Index().Where(p => p.Item.Value > 3).Select(p => p.Index * 10 + p.Item.Id));
        Same((q, _) => q.Select(x => x.Id).Index().Where(p => p.Item > 3).Select(p => p.Index));
        Same((q, _) => q.Index().GroupBy(p => p.Index / 3).OrderBy(g => g.Key).Select(g => g.Sum(p => p.Item.Value)));
        Same((q, _) => q.Index().First(p => p.Item.Id == 3).Index);
        Same((q, _) => q.Index().Max(p => p.Index));
        Same((q, r) => q.Index().Join(r, p => p.Index, k => k.Id, (p, k) => new { p.Item.Id, k.Name }));
        Same((q, r) => r.Select(k => q.Where(x => x.Kind == k.Id).Index().Max(p => p.Index)));
        // Tuples were numbered from their own first member.
        Same((q, _) => q.Select(x => ValueTuple.Create(x.Id, x.Name)).Index());
        Same((q, _) => q.Select(x => ValueTuple.Create(x.Value, x.Id)).Index().Where(p => p.Item.Item1 > 4 && p.Index > 0).Select(p => new { p.Index, p.Item.Item1, p.Item.Item2 }));
        Same((q, _) => q.Index().Index());
        Same((q, _) => q.Index().Index().Where(p => p.Index > 1).Select(p => p.Item.Index * 10 + p.Item.Item.Id));
    }

    [Fact]
    public void CountBy_of_any_key()
    {
        Same((q, _) => q.CountBy(x => x.Kind));
        Same((q, _) => q.CountBy(x => x.Kind % 2).OrderBy(p => p.Key));
        Same((q, _) => q.CountBy(x => x.Name.ToUpper()).OrderBy(p => p.Key).Select(p => new { p.Key, p.Value }));
        Same((q, _) => q.CountBy(x => new { x.Kind, x.Name }).OrderByDescending(p => p.Value).First());
        Same((q, _) => q.CountBy(x => new { x.Kind, x.Name }).Select(p => p.Key.Name));
        Same((q, _) => q.CountBy(x => x.Value > 4).Max(p => p.Value));
        Same((q, _) => q.CountBy(_ => 1));
        Same((_, r) => r.CountBy(k => k));
    }

    private class Named { public Named() { } public Named(long kind, string name) { Kind = (int)kind + 100; Name = name; } public int Kind { get; set; } public string Name { get; set; } public override string ToString() => $"{Kind}{Name}"; }

    /// <summary>Keys of several members, of which an inner group's are named alike.</summary>
    [Fact]
    public void The_key_of_several_members_is_the_groups_own()
    {
        Same((q, _) => q.GroupBy(x => new { x.Kind, x.Name }).OrderBy(g => g.Key.Kind).ThenBy(g => g.Key.Name).Select(g => new { g.Key.Kind, A = g.GroupBy(x => new { Kind = x.Value, x.Name }).Max(h => h.Key.Kind) }));
        Same((q, _) => q.GroupBy(x => new { x.Kind, x.Name }).OrderBy(g => g.GroupBy(x => new { Kind = -x.Value, x.Name }).Max(h => h.Key.Kind)).ThenBy(g => g.Key.Name).Select(g => g.Key.Name));
        Same((q, _) => q.GroupBy(x => new { x.Kind, x.Name }).Where(g => g.GroupBy(x => new { Kind = x.Value }).First().Key.Kind > 4).OrderBy(g => g.Key.Kind).ThenBy(g => g.Key.Name).Select(g => g.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).Select(g => new { G = g.Key, P = g.CountBy(x => x.Value).First() }).OrderBy(r => r.P.Key).ThenBy(r => r.G).Select(r => r.G));
        Same((q, _) => q.GroupBy(x => x.Kind).Select(g => new { g, N = g.Count() }).OrderBy(r => r.g.Key).Select(r => r.g.Key));
        Same((q, _) => from x in q group x by x.Kind into g let top = g.OrderByDescending(x => x.Value).First() orderby top.Id, g.Key select new { g.Key, top.Name });
    }

    [Fact]
    public void What_a_callback_lists_and_reads_twice()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Count(x => x.Value > g.Average(y => y.Value) || x.Value == g.Min(y => y.Value))));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Concat(g).OrderBy(x => x.Name).Select(x => x.Id)));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Tags).Order()));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, A = g.SelectMany(x => x.Tags).Where(t => t > 1) }));
        Same((q, r) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Count(x => r.Any(k => k.Id == x.Id))));
        // A callback has no rows of another query.
        Refused(q => q.GroupBy(x => x.Kind).Select(g => g.Where(x => q.Select(y => y.Value).Contains(x.Id)).Count()));
    }

    [Fact]
    public void Values_of_the_group_beside_its_rows_have_their_types()
    {
        Same((q, _) => q.GroupBy(x => x.Kind).SelectMany(g => g.Select(x => new { x.Id, Sum = (long)g.Max(y => y.Value), N = g.LongCount(), A = g.Average(y => y.Value) })).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => new { x.Kind, x.Name }).SelectMany(g => g.Select(x => new { x.Id, g.Key.Kind, First = g.First().Name })).OrderBy(p => p.Id));
        Same((q, _) => q.GroupBy(x => x.Kind, x => x.Value).SelectMany(g => g.OrderBy(v => v).Take(1)).OrderBy(v => v));
        // The key of something else is not the group's.
        Refused(q => q.GroupBy(x => x.Kind).SelectMany(g => g.Where(x => x.Value == g.CountBy(y => y.Value).First().Key)));
    }

    /// <summary>An object without a constructor over its members is written by its setters.</summary>
    [Fact]
    public void An_entity_of_setters_is_a_key()
    {
        using var rows = DataFrame.From<Row>(Rows);
        var groups = rows.AsQueryable<Row>().Select(x => new Named { Kind = x.Kind, Name = x.Name }).GroupBy(x => x).OrderBy(g => g.Key.Kind).ThenBy(g => g.Key.Name).Select(g => new { g.Key.Kind, g.Key.Name, N = g.Count() }).ToList();
        Assert.Equal(Rows.GroupBy(x => (x.Kind, x.Name)).OrderBy(g => g.Key.Kind).ThenBy(g => g.Key.Name).Select(g => new { g.Key.Kind, g.Key.Name, N = g.Count() }), groups);
    }

    /// <summary>A row of the query around a subquery over groups has a Key of its own, which was taken for the groups', silently.</summary>
    [Fact]
    public void The_key_of_a_row_around_is_not_the_groups()
    {
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).Select(p => q.GroupBy(x => x.Id).Select(h => h.Key * 10 + p.Key).Max()));
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).Select(p => q.GroupBy(x => x.Id).Select(h => p.Key).Max()));
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).Select(p => q.GroupBy(x => x.Id).Select(h => h.Count() + p.Key).Max()));
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).Select(p => q.GroupBy(x => x.Id).Select(h => h.Sum(x => x.Value * p.Key)).Max()));
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).Select(p => q.GroupBy(x => x.Id).Where(h => h.Key > p.Key).Count()));
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).Select(p => q.GroupBy(x => x.Id).OrderBy(h => -h.Key * p.Key).Select(h => h.Key + p.Key).First()));
        Same((q, _) => q.CountBy(x => x.Kind).OrderBy(p => p.Key).SelectMany(p => q.GroupBy(x => x.Id).Select(h => new { h.Key, P = p.Key, S = h.Key + p.Key })).OrderBy(r => r.P).ThenBy(r => r.Key));
        Same((q, _) => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => q.GroupBy(x => x.Id).Select(h => h.Key * 10 + g.Key).Max()));
    }

    private record Keyed(int Id, int Kind, Inner In);
    private record Inner(int Key, string Tag);

    [Fact]
    public void A_member_named_Key_of_an_element_is_its_own()
    {
        Keyed[] list = [new(1, 1, new(7, "p")), new(2, 2, new(6, "q")), new(3, 1, new(5, "r")), new(4, 3, new(4, "s"))];
        using var df = DataFrame.From<Keyed>(list);
        void SameKeyed(Func<IQueryable<Keyed>, object> query) => Assert.Equal(Text(query(list.AsQueryable())), Text(query(df.AsQueryable<Keyed>())));
        SameKeyed(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, A = g.OrderBy(x => x.Id).First().In.Key }));
        SameKeyed(q => q.GroupBy(x => x.Kind).OrderBy(g => g.OrderBy(x => x.Id).First().In.Key).Select(g => g.Key));
        SameKeyed(q => q.GroupBy(x => x.Kind).Where(g => g.OrderBy(x => x.Id).First().In.Key > 5).OrderBy(g => g.Key).Select(g => g.Key));
        SameKeyed(q => q.GroupBy(x => new { x.Kind, x.In.Key }).OrderBy(g => g.Key.Key).Select(g => new { g.Key.Key, g.Key.Kind }));
    }

    /// <summary>A refusal names what the first, engine-run form does not translate; the last resort of one grouping is not another's first.</summary>
    [Fact]
    public void Callbacks_of_whole_groups_are_the_last_resort()
    {
        using var rows = DataFrame.From<Row>(Rows);
        var q = rows.AsQueryable<Row>();
        var refusal = Assert.Throws<PolarsPushdownException>(() => q.GroupBy(x => x.Kind).Where(g => Weight(g.Key) > 1).Select(g => new { g.Key, A = g.GroupBy(x => x.Name).Count(h => h.Count() > g.Key) }).ToList());
        Assert.Contains("A value the steps over the groups read is not translated", refusal.Message);
        var weighted = q.GroupBy(x => x.Kind).OrderBy(g => Weight(g.Sum(x => x.Value))).Select(g => g.Key);
        string callback = weighted.Explain().Split('\n').Single(line => line.Contains("Weight("));
        Assert.Contains(callback, q.GroupBy(x => x.Kind).Select(g => g.SelectMany(x => x.Tags).Count()).Concat(weighted).Explain());
    }

    /// <summary>The texts of a group joined into one (<c>string.Join</c> over the group's values): a list of them joined by the engine, the query's elements no groups.</summary>
    [Fact]
    public void A_groups_texts_are_joined_by_the_engine()
    {
        Native(q => q.GroupBy(x => x.Kind).Select(g => new { g.Key, All = string.Join(",", g.Select(x => x.Name)) }).OrderBy(r => r.Key));
        Native(q => q.GroupBy(x => x.Kind).Select(g => string.Join('|', g.Select(x => x.Name))).OrderBy(s => s));
    }
}
