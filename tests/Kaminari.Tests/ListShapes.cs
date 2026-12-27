namespace Kaminari.Tests;

public static partial class Shapes
{
    private static readonly int[] SomeCounts = [3, -7, 11];

    private static ListShape OfLists(string name, Func<IQueryable<Basket>, IQueryable> query, bool ordered = true) => new(name, query, ordered);

    /// <summary>The shapes over rows with lists (<see cref="Rows.Baskets"/>).</summary>
    public static readonly ListShape[] Lists =
    [
        OfLists("list rows", static b => b),
        OfLists("list members", static b => b.Select(static x => new { x.Id, x.Counts, x.Names, x.Scores })),
        OfLists("list where id", static b => b.Where(static x => x.Id % 3 == 0)),
        OfLists("list Length", static b => b.Select(static x => x.Counts.Length)),
        OfLists("list Count()", static b => b.Select(static x => x.Names.Count())),
        OfLists("list where Length", static b => b.Where(static x => x.Counts.Length > 3).Select(static x => x.Id)),
        OfLists("list Any()", static b => b.Where(static x => x.Units.Any()).Select(static x => x.Id)),
        OfLists("list indexer", static b => b.Where(static x => x.Counts.Length > 2).Select(static x => x.Counts[2])),
        OfLists("list indexer by column", static b => b.Where(static x => x.Counts.Length > x.Id % 4).Select(static x => x.Counts[x.Id % 4])),
        OfLists("list First()", static b => b.Where(static x => x.Counts.Length > 0).Select(static x => x.Counts.First())),
        OfLists("list Last()", static b => b.Where(static x => x.Counts.Length > 0).Select(static x => x.Counts.Last())),
        OfLists("list FirstOrDefault() of texts", static b => b.Select(static x => x.Names.FirstOrDefault())),
        OfLists("list Sum int", static b => b.Select(static x => x.Counts.Sum())),
        OfLists("list Sum long", static b => b.Select(static x => x.Units.Sum())),
        OfLists("list Sum decimal", static b => b.Select(static x => x.Amounts.Sum())),
        OfLists("list Sum nullable double", static b => b.Where(static x => x.Scores != null).Select(static x => x.Scores!.Sum())),
        OfLists("list Average int", static b => b.Where(static x => x.Counts.Length > 0).Select(static x => x.Counts.Average())),
        OfLists("list Average nullable double", static b => b.Where(static x => x.Scores != null).Select(static x => x.Scores!.Average())),
        OfLists("list Min int", static b => b.Where(static x => x.Counts.Length > 0).Select(static x => x.Counts.Min())),
        OfLists("list Max int", static b => b.Where(static x => x.Counts.Length > 0).Select(static x => x.Counts.Max())),
        OfLists("list Max long", static b => b.Where(static x => x.Units.Length > 0).Select(static x => x.Units.Max())),
        OfLists("list Min decimal", static b => b.Where(static x => x.Amounts.Length > 0).Select(static x => x.Amounts.Min())),
        OfLists("list Max nullable double", static b => b.Where(static x => x.Scores != null).Select(static x => x.Scores!.Max())),
        OfLists("list Min nullable double", static b => b.Where(static x => x.Scores != null).Select(static x => x.Scores!.Min())),
        OfLists("list Min text", static b => b.Select(static x => x.Names.Min())),
        OfLists("list Contains literal", static b => b.Where(static x => x.Counts.Contains(3)).Select(static x => x.Id)),
        OfLists("list Contains column", static b => b.Where(static x => x.Counts.Contains(x.Id % 20)).Select(static x => x.Id)),
        OfLists("list Contains text", static b => b.Where(static x => x.Names.Contains("bread")).Select(static x => x.Id)),
        OfLists("list Contains null", static b => b.Where(static x => x.Names.Contains(null)).Select(static x => x.Id)),
        OfLists("list string.Join", static b => b.Select(static x => string.Join(",", x.Names))),
        OfLists("list string.Join ints", static b => b.Select(static x => string.Join("|", x.Counts))),
        OfLists("list of columns", static b => b.Select(static x => new[] { x.Id, x.Counts.Length })),
        OfLists("list of columns Sum", static b => b.Select(static x => new[] { x.Id, x.Counts.Length, 7 }.Sum())),
        OfLists("list where array Contains member item", static b => b.Where(static x => x.Counts.Length > 0 && SomeCounts.Contains(x.Counts[0])).Select(static x => x.Id)),
        OfLists("list order by Length", static b => b.OrderBy(static x => x.Counts.Length).ThenBy(static x => x.Id).Select(static x => x.Id)),
        OfLists("list group by Length", static b => b.GroupBy(static x => x.Counts.Length).Select(static g => new { g.Key, N = g.Count(), S = g.Sum(static x => x.Counts.Sum()) }), false),
        // 5b
        OfLists("list Take", static b => b.Select(static x => x.Counts.Take(2).ToArray())),
        OfLists("list Skip", static b => b.Select(static x => x.Counts.Skip(2).ToArray())),
        OfLists("list TakeLast", static b => b.Select(static x => x.Counts.TakeLast(2).ToArray())),
        OfLists("list Reverse", static b => b.Select(static x => x.Names.Reverse().ToArray())),
        OfLists("list Order", static b => b.Select(static x => x.Counts.Order().ToArray())),
        OfLists("list OrderDescending", static b => b.Select(static x => x.Units.OrderDescending().ToArray())),
        OfLists("list Distinct", static b => b.Select(static x => x.Names.Distinct().ToArray())),
        OfLists("list Distinct Count", static b => b.Select(static x => x.Counts.Distinct().Count())),
        OfLists("list Intersect", static b => b.Select(static x => x.Counts.Intersect(SomeCounts).ToArray())),
        OfLists("list Union", static b => b.Select(static x => x.Counts.Union(SomeCounts).ToArray())),
        OfLists("list Except", static b => b.Select(static x => x.Counts.Except(SomeCounts).ToArray())),
        OfLists("list SequenceEqual", static b => b.Where(static x => x.Counts.SequenceEqual(x.Counts)).Select(static x => x.Id)),
        // Step 6: rows made of the items, and lists made of the rows of a group.
        OfLists("list SelectMany", static b => b.SelectMany(static x => x.Counts)),
        OfLists("list SelectMany texts", static b => b.Where(static x => x.Id % 2 == 0).SelectMany(static x => x.Names)),
        OfLists("list SelectMany nullable", static b => b.Where(static x => x.Scores != null).SelectMany(static x => x.Scores!)),
        OfLists("list SelectMany with row", static b => b.SelectMany(static x => x.Units, static (x, unit) => new { x.Id, unit, x.Names })),
        OfLists("list SelectMany Where", static b => b.SelectMany(static x => x.Counts.Where(static v => v > 0))),
        OfLists("list SelectMany Select", static b => b.SelectMany(static x => x.Units.Select(static v => v * 2))),
        OfLists("list SelectMany Take", static b => b.SelectMany(static x => x.Counts).Take(40)),
        OfLists("list SelectMany grouped", static b => b.SelectMany(static x => x.Counts, static (x, count) => new { x.Id, count }).GroupBy(static r => r.count % 3).Select(static g => new { g.Key, N = g.Count(), S = g.Sum(static r => r.Id) }), false),
        OfLists("list group lists", static b => b.GroupBy(static x => x.Id % 4).Select(static g => new { g.Key, Lengths = g.Select(static x => x.Counts.Length).ToArray(), Lists = g.Select(static x => x.Names).ToArray() }), false),
        OfLists("list SelectMany and back", static b => b.SelectMany(static x => x.Counts, static (x, count) => new { x.Id, count }).GroupBy(static r => r.Id).Select(static g => new { g.Key, Counts = g.Select(static r => r.count).ToArray() }), false),
        // Step 7: an expression of each item.
        OfLists("list Any predicate", static b => b.Where(static x => x.Counts.Any(static v => v > 10)).Select(static x => x.Id)),
        OfLists("list All predicate", static b => b.Where(static x => x.Counts.All(static v => v > -10)).Select(static x => x.Id)),
        OfLists("list Count predicate", static b => b.Select(static x => x.Counts.Count(static v => v > 0))),
        OfLists("list Select", static b => b.Select(static x => x.Counts.Select(static v => v * 2).ToArray())),
        OfLists("list Where", static b => b.Select(static x => x.Counts.Where(static v => v > 0).ToArray())),
        OfLists("list Any of decimals", static b => b.Where(static x => x.Amounts.Any(static v => v * 1.1m > 900m)).Select(static x => x.Id)),
        OfLists("list Any of texts", static b => b.Where(static x => x.Names.Any(static v => v != null && v.StartsWith("b"))).Select(static x => x.Id)),
        OfLists("list Select texts", static b => b.Select(static x => x.Names.Select(static v => v == null ? "none" : v.ToUpper()).ToArray())),
        OfLists("list Where Select Sum", static b => b.Select(static x => x.Units.Where(static v => v % 2 == 0).Select(static v => v / 3).Sum())),
        OfLists("list Select Contains", static b => b.Select(static x => x.Counts.Select(static v => v % 5).Contains(3))),
    ];
}
