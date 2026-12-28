using System.Collections;
using System.Globalization;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Lists of a row put together with collections the query has captured (Union, Intersect, Except, SequenceEqual), and the item
/// a list may not have (FirstOrDefault, LastOrDefault, ElementAtOrDefault). Compared with LINQ to Objects.
/// </summary>
public class LinqListSetTests
{
    private record Held(int Id, int[] Counts, string[] Names, decimal[] Amounts);

    private static readonly Held[] Rows =
    [
        new(1, [5, 3, 5, -7], ["dates", null, "dates"], [1.50m, 2.25m]), new(2, [], [], []), new(3, [11], [null], [20m, 20m]),
        new(4, [0, 3, 8, 3], ["bread", "a text of more than twelve bytes", "bread"], [0.75m]), new(5, [2, 9], ["zebra"], [1.5m]),
    ];

    private static readonly int[] Some = [3, -7, 11, 3], None = [];
    private static readonly HashSet<int> Set = [3, 5];
    private static readonly string[] Texts = ["dates", null, "zebra"];
    private static readonly decimal[] Prices = [1.5m, 20m];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        decimal d => d.ToString("0.####", CultureInfo.InvariantCulture),
        ITuple t => $"({string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        _ when value.GetType().Name.Contains("AnonymousType") => $"{{{string.Join(",", value.GetType().GetProperties().Select(p => Text(p.GetValue(value))))}}}",
        _ => value.ToString(),
    };

    private static void Same(Func<IQueryable<Held>, IQueryable> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var rows = DataFrame.From<Held>(Rows);
        string expected = Text(query(Rows.AsQueryable())), actual = Text(query(rows.AsQueryable<Held>()));
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    [Fact]
    public void Lists_beside_captured_collections()
    {
        Same(q => q.Select(x => x.Counts.Union(Some).ToArray()));
        Same(q => q.Select(x => Some.Union(x.Counts).ToArray()));
        Same(q => q.Select(x => x.Counts.Union(None).ToArray()));
        Same(q => q.Select(x => x.Names.Union(Texts).ToArray()));
        Same(q => q.Select(x => x.Amounts.Union(Prices).ToArray()));
        Same(q => q.Select(x => x.Counts.Intersect(Some).ToArray()));
        Same(q => q.Select(x => Some.Intersect(x.Counts).ToArray()));
        Same(q => q.Select(x => x.Counts.Intersect(Set).Count()));
        Same(q => q.Select(x => x.Names.Intersect(Texts).ToArray()));
        Same(q => q.Select(x => x.Amounts.Intersect(Prices).ToArray()));
        Same(q => q.Select(x => x.Counts.Except(Some).ToArray()));
        Same(q => q.Select(x => Some.Except(x.Counts).ToArray()));
        Same(q => q.Select(x => x.Counts.Except(None).ToArray()));
        // The items left keep their order, whichever are taken out.
        Same(q => q.Select(x => x.Counts.Except(x.Counts.Take(1)).ToArray()));
        Same(q => q.Select(x => x.Names.Except(Texts).ToArray()));
        Same(q => q.Where(x => x.Counts.SequenceEqual(None) || x.Names.SequenceEqual(new[] { "zebra" })).Select(x => x.Id));
    }

    [Fact]
    public void An_item_that_may_not_be_there()
    {
        Same(q => q.Select(x => new { A = x.Counts.FirstOrDefault(), B = x.Names.FirstOrDefault(), C = x.Amounts.FirstOrDefault() }));
        Same(q => q.Select(x => new { A = x.Counts.LastOrDefault(), B = x.Names.LastOrDefault(), C = x.Amounts.LastOrDefault() }));
        Same(q => q.Select(x => new { A = x.Counts.FirstOrDefault(-1), B = x.Names.FirstOrDefault("none"), C = x.Counts.LastOrDefault(x.Id) }));
        Same(q => q.Select(x => new { A = x.Counts.FirstOrDefault(v => v > 5), B = x.Names.LastOrDefault(v => v != null), C = x.Counts.FirstOrDefault(v => v > 5, -1) }));
        Same(q => q.Select(x => new { A = x.Counts.ElementAtOrDefault(1), B = x.Names.ElementAtOrDefault(x.Id - 1), C = x.Counts.ElementAtOrDefault(x.Id - 2) }));
        Same(q => q.Where(x => x.Counts.FirstOrDefault() == 0).Select(x => x.Id));
    }
}
