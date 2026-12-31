using static Kaminari.Tests.UserMethods;

namespace Kaminari.Tests;

// Queries whose functions others of SqlFunctions.cs call too: where a call may stand. Not for the Native AOT app, as in UserMethods.Rows.cs.
internal static partial class SqlFunctions
{
    public static readonly (string Name, string Text, Func<object?> Expected)[] OfRows =
    [
        ("a key", "SELECT band(Price) AS b, count(*), sum(Id) FROM items GROUP BY band(Price) HAVING band(max(Price)) <> 'none' ORDER BY b",
            static () => Items.GroupBy(static x => Open.Band(x.Price)).OrderBy(static g => g.Key, StringComparer.Ordinal).Select(static g => (g.Key, g.LongCount(), g.Sum(static x => (long)x.Id)))),
        ("a filter and an order", "SELECT Id FROM items WHERE taxed(Price) > 1000 AND is_dear(Price, Cost) ORDER BY scaled(-Price)",
            static () => Items.Where(static x => Open.Taxed(x.Price) > 1000 && Open.IsDear(x.Price, x.Cost)).OrderBy(static x => -x.Price * 3).Select(static x => x.Id)),
        ("in an aggregate, over a window", "SELECT Id, max(taxed(Price)) OVER (PARTITION BY Id % 7) FROM items ORDER BY Id",
            static () => Items.Select(static x => (x.Id, Items.Where(y => y.Id % 7 == x.Id % 7).Max(static y => Open.Taxed(y.Price))))),
        ("of a sum", "SELECT taxed(sum(Price)), sum(taxed(Price)) > 0 FROM items", static () => (object?)(((double, bool)[])[(Open.Taxed(Items.Sum(static x => x.Price)), true)])),
        ("of a window", "SELECT Id, taxed(max(Price) OVER (PARTITION BY Id % 7)), band(avg(taxed(Price)) OVER ()) FROM items ORDER BY Id",
            static () => Items.Select(static x => (x.Id, Open.Taxed(Items.Where(y => y.Id % 7 == x.Id % 7).Max(static y => y.Price)), Open.Band(Items.Average(static y => Open.Taxed(y.Price)))))),
        ("of some rows, of each value once", "SELECT Id % 7, sum(DISTINCT halved(Stock)), max(taxed(Price)) FILTER (IsOpen), list_sum(list(halved(Id) ORDER BY Id DESC)) FROM items GROUP BY 1 ORDER BY 1",
            static () => Items.GroupBy(static x => x.Id % 7).OrderBy(static g => g.Key).Select(static g => (g.Key, g.Select(static x => (long?)Open.Halved(x.Stock)).Distinct().Sum()!.Value, g.Where(static x => x.IsOpen).Max(static x => Open.Taxed(x.Price)), g.Sum(static x => (long?)Open.Halved(x.Id))!.Value))),
        ("within one another", "SELECT band(taxed(tariff(Price))) FROM items ORDER BY Id", static () => Items.Select(static x => Open.Band(Open.Taxed(x.Price * 1.5)))),
        ("made in SQL", "SELECT levied(Price, 1), levied(Id, Price), levies(Price, [1, 2]) FROM items ORDER BY Id", static () => Items.Select(static x => (Open.Taxed(x.Price) + 1, Open.Taxed(x.Id) + x.Price, Open.Taxed(x.Price) + 2 * Open.Taxed(x.Price)))),
        ("in a branch that is taken", "SELECT CASE WHEN Id % 3 <> 0 THEN per_unit(Price, Id % 3) ELSE -1 END, coalesce(Stock, CASE WHEN Id % 3 = 0 THEN halved(Id) END) FROM items ORDER BY Id",
            static () => Items.Select(static x => (x.Id % 3 != 0 ? Open.PerUnit(x.Price, x.Id % 3) : -1, x.Stock ?? Open.Halved(x.Id)))),
        ("behind a filter", "SELECT per_unit(Price, Id % 3) FROM items WHERE Id % 3 <> 0 ORDER BY Id", static () => Items.Where(static x => x.Id % 3 != 0).Select(static x => Open.PerUnit(x.Price, x.Id % 3))),
        ("without a table", "SELECT band(5), taxed(1)", static () => (object?)(((string, double)[])[("low", Open.Taxed(1))])),
        ("for each item of a list", "SELECT list_sum(list_transform([Id, 2], x -> same_long(x) * 2)) FROM items ORDER BY Id", static () => Items.Select(static x => (decimal)((x.Id + 2) * 2))),
        ("in a join and a subquery", "SELECT a.Id FROM items a JOIN items b ON band(a.Price) = band(b.Price) AND a.Id = b.Id + 1 WHERE a.Id IN (SELECT halved(Stock) FROM items) ORDER BY 1",
            static () => Items.Skip(1).Where(static x => Open.Band(x.Price) == Open.Band(x.Price - 0.75) && Items.Any(y => Open.Halved(y.Stock) == x.Id)).Select(static x => x.Id)),
        ("all the rows' values, tested", "SELECT folded(list(Id ORDER BY Id)) FROM items HAVING at_rank(list(Price), 0.5) > 5", static () => (object?)(int[])[Several.Folded([.. Items.Select(static x => x.Id)])]),
        ("a partition's values", "SELECT Id, at_rank(list(Price) OVER (PARTITION BY Id % 7), 0.5) FROM items ORDER BY Id", static () => Items.Select(static x => (x.Id, Several.AtRank([.. Items.Where(y => y.Id % 7 == x.Id % 7).Select(static y => y.Price)], 0.5)))),
        ("a group's rows", "SELECT weeks(list(w ORDER BY step), 3000), folded(list_transform(list(w ORDER BY step), x -> x.step)), weeks(list(w ORDER BY step) FILTER (step > 100), 3000) FROM (SELECT Name, Price AS quantity, Id AS step FROM items) w GROUP BY step % 7 ORDER BY step % 7",
            static () => ByKey(static g => (Several.Weeks([.. g.Select(static x => new Week(x.Id, x.Price))], 3000), Several.Folded([.. g.Select(static x => x.Id)]), Several.Weeks([.. g.Where(static x => x.Id > 100).Select(static x => new Week(x.Id, x.Price))], 3000)))),
        ("in FROM, of the text's own values", "SELECT * FROM unmet([{'step': 1, 'quantity': 5}, {'step': 2, 'quantity': 3.5}], 6) UNION ALL SELECT u, count(*) FROM upto(7) u JOIN items i ON i.Id = u GROUP BY u ORDER BY 1",
            static () => (object?)(((int, double)[])[(2, 2.5), (70, 1), (71, 1), (72, 1)])),
        ("in FROM, grouped and in EXISTS", "SELECT u.step % 4 AS s, count(*), sum(u.quantity) > 0 FROM items i, unmet([{'step': i.Id, 'quantity': i.Price}], 1000) u WHERE EXISTS (SELECT 1 FROM upto(i.Id) o WHERE o > 0) GROUP BY s ORDER BY s",
            static () => Items.Where(static x => x.Id % 4 != 0 && x.Price > 1000).GroupBy(static x => x.Id % 4).OrderBy(static g => g.Key).Select(static g => (g.Key, g.LongCount(), true))),
        ("several values given, as rows", "SELECT Id, unnest(upto(Id)) FROM items ORDER BY 1, 2", static () => Items.SelectMany(static x => Several.Upto(x.Id), static (x, i) => (x.Id, i))),
    ];
}
