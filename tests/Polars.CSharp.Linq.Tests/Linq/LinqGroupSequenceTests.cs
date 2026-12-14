using System.Collections;
using System.Runtime.CompilerServices;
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
        Refused(q => q.Select(x => ValueTuple.Create(x.Id, x.Name)).Index());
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
}
