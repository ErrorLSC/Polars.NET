using System.Data.Common;
using System.Runtime.CompilerServices;
using Kaminari.Linq;
using static Kaminari.Tests.UserMethods;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>
/// SQL that calls functions of the caller's (<c>SqlCatalog.AddFunction</c>), beside LINQ to Objects calling them: through delegates in Kaminari.Tests, which has no generated code, and
/// through generated code, under the JIT and Native AOT, in Kaminari.Aot.Tests.
/// </summary>
internal static class SqlFunctions
{
    /// <summary>The items as a table, and the functions.</summary>
    public static SqlCatalog Catalog()
    {
        SqlCatalog catalog = new();
        catalog.Add("items", Items.AsQuery());
        double by = 3;
        Tariff tariff = new(1.5);
        Func<int?, int?> halved = Open.Halved;
        catalog.AddFunction("band", Open.Band);
        catalog.AddFunction("Taxed", Open.Taxed);
        catalog.AddFunction("scaled", (double price) => price * by);
        catalog.AddFunction("tariff", tariff.Of);
        catalog.AddFunction("halved", halved);
        catalog.AddFunction("joined", Open.Joined);
        catalog.AddFunction("rounded", Open.Rounded);
        catalog.AddFunction("later", Open.Later);
        catalog.AddFunction("next_month", Open.NextMonth);
        catalog.AddFunction("noon", Open.Noon);
        catalog.AddFunction("tomorrow", Open.Tomorrow);
        catalog.AddFunction("turned", Open.Turned);
        catalog.AddFunction("other", Open.Other);
        catalog.AddFunction("other_or_null", Open.OtherOrNull);
        catalog.AddFunction("capital", Open.Upper);
        catalog.AddFunction("mixed", Open.Mixed);
        catalog.AddFunction("weighed", Open.Weighed);
        catalog.AddFunction("per_unit", Open.PerUnit);
        catalog.AddFunction("is_dear", Open.IsDear);
        catalog.AddFunction("same_long", (Func<long, long>)Open.Same);
        catalog.AddFunction("local", Local);
        catalog.AddFunction("own", Own);
        catalog.AddFunction("limited", new Limit(500).Cut);
        catalog.AddFunction("at_rank", Several.AtRank);
        catalog.AddFunction("folded", Several.Folded);
        catalog.AddFunction("of_list", Several.OfList);
        catalog.AddFunction("texts", Several.Texts);
        catalog.AddFunction("both", Several.Both);
        catalog.AddFunction("moments", Several.Moments);
        catalog.AddFunction("kinds", Several.Kinds);
        catalog.AddFunction("grades", Several.Grades);
        catalog.AddFunction("tags", Several.Tags);
        catalog.AddFunction("weeks", Several.Weeks);
        catalog.AddFunction("marked", Several.Marked);
        catalog.AddFunction("summed", Several.Summed);
        catalog.AddFunction("last_mark", Several.LastMark);
        catalog.AddFunction("halves", Several.Halves);
        catalog.AddFunction("running", Several.Running);
        catalog.AddFunction("upto", Several.Upto);
        catalog.AddFunction("unmet", Several.Unmet);
        catalog.AddFunction("marks", Several.Marks);
        catalog.AddFunction("both_grades", Several.BothGrades);
        catalog.AddFunction("least_key", LeastKey);
        catalog.AddFunction("keys", (Keyed[] all) => all.Select(static k => k.Key));
        catalog.Execute("CREATE FUNCTION levied(price DOUBLE, more) RETURNS DOUBLE RETURN taxed(price) + more");
        catalog.Execute("CREATE FUNCTION levies(price, l) AS list_sum(list_transform(l, x -> x * taxed(price)))");
        return catalog;

        static string Local(int id, bool isOpen) => isOpen ? $"open {id}" : "shut";
    }

    public sealed record Keyed(Guid Key, int CustomerId, Grade? Grade);

    internal static Keyed? LeastKey(IReadOnlyList<Keyed> all) => all.Count % 2 == 0 ? null : all.MinBy(static k => k.Key);

    // (Named here alone: no query of LINQ's has code made for it.)
    internal static string? Own(DateOnly day, short small, float rate) => small % 2 == 0 ? null : $"{day.Day}/{small}/{(int)rate}";

    /// <summary>The rows a query of the catalog gives, a value or a tuple of them each. (Read without a type: each type of rows is much code of a native app.)</summary>
    public static List<object?> Run(string sql)
    {
        using DbDataReader reader = Catalog().Query(sql).ToDataReader();
        List<object?> rows = [];
        while (reader.Read())
        {
            object?[] values = [.. Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? null : reader.GetValue(i))];
            rows.Add(values is [var one] ? one : new Row(values));
        }
        return rows;
    }

    private sealed class Row(object?[] values) : ITuple
    {
        public object? this[int index] => values[index];

        public int Length => values.Length;
    }

    /// <summary>A query of the catalog, and what LINQ to Objects gives.</summary>
    public static readonly (string Name, string Text, Func<object?> Expected)[] Queries =
    [
        ("a method, in any case", "SELECT Id, BAND(Price), \"Band\"(Price * 2) FROM items ORDER BY Id", static () => Items.Select(static x => (x.Id, Open.Band(x.Price), Open.Band(x.Price * 2)))),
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
        ("a lambda, a local function", "SELECT scaled(Price), local(Id, IsOpen), own(Day, Small, Rate), limited(Price) FROM items ORDER BY Id", static () => Items.Select(static x => (x.Price * 3, x.IsOpen ? $"open {x.Id}" : "shut", Own(x.Day, x.Small, x.Rate), Math.Min(x.Price, 500)))),
        ("nulls", "SELECT halved(Stock), joined(Name, Note), weighed(Weight, -1), taxed(Weight), taxed(NULL), halved(NULL) FROM items ORDER BY Id",
            static () => Items.Select(static x => (Open.Halved(x.Stock), Open.Joined(x.Name, x.Note), Open.Weighed(x.Weight, -1), x.Weight is { } w ? Open.Taxed(w) : (double?)null, (double?)null, (int?)null))),
        ("decimals", "SELECT rounded(Cost, 3), rounded(Cost::DECIMAL(12, 4), Tiny::INTEGER % 4), rounded(Id, 2), rounded(1.25, 1) FROM items ORDER BY Id",
            static () => Items.Select(static x => (Open.Rounded(x.Cost, 3), Open.Rounded(x.Cost, x.Tiny % 4), Open.Rounded(x.Id, 2), Open.Rounded(1.25m, 1)))),
        ("dates and times", "SELECT later(At, Took), next_month(Day), noon(Clock), epoch_ms(tomorrow(Seen)), later(Day, INTERVAL '2 hours'), next_month('2024-01-31'), later('2024-01-31 10:00:00', Took) FROM items ORDER BY Id",
            static () => Items.Select(static x => (Open.Later(x.At, x.Took), Open.NextMonth(x.Day), Open.Noon(x.Clock), Open.Tomorrow(x.Seen).ToUnixTimeMilliseconds(), Open.Later(x.Day.ToDateTime(default), TimeSpan.FromHours(2)), new DateOnly(2024, 2, 29), Open.Later(new(2024, 1, 31, 10, 0, 0), x.Took)))),
        ("UUIDs", "SELECT turned(\"Key\"), turned(turned(\"Key\")) = \"Key\", turned('00112233-4455-6677-8899-aabbccddeeff'), turned(\"Key\")::VARCHAR FROM items ORDER BY Id",
            static () => Items.Select(static x => (Open.Turned(x.Key), true, Open.Turned(new("00112233-4455-6677-8899-aabbccddeeff")), Open.Turned(x.Key).ToString()))),
        ("enums by their names", "SELECT other(Grade), other('High'), other_or_null(Maybe), other(Grade) = 'High', other(7::UTINYINT) FROM items ORDER BY Id",
            static () => Items.Select(static x => (Open.Other(x.Grade).ToString(), "Low", Open.OtherOrNull(x.Maybe)?.ToString(), Open.Other(x.Grade) == Grade.High, "Low"))),
        ("characters", "SELECT capital(Letter), capital('q') FROM items ORDER BY Id", static () => Items.Select(static x => (Open.Upper(x.Letter).ToString(), "Q"))),
        ("numbers widened", "SELECT mixed(Big, Rate, Small, Tiny), mixed(Id, Small, Tiny, 3), taxed(Id), taxed(Cost), taxed(2), taxed(2.5), same_long(Id) FROM items ORDER BY Id",
            static () => Items.Select(static x => (Open.Mixed(x.Big, x.Rate, x.Small, x.Tiny), Open.Mixed(x.Id, x.Small, x.Tiny, 3), Open.Taxed(x.Id), Open.Taxed((double)x.Cost), Open.Taxed(2), Open.Taxed(2.5), (long)x.Id))),
        ("in a branch that is taken", "SELECT CASE WHEN Id % 3 <> 0 THEN per_unit(Price, Id % 3) ELSE -1 END, coalesce(Stock, CASE WHEN Id % 3 = 0 THEN halved(Id) END) FROM items ORDER BY Id",
            static () => Items.Select(static x => (x.Id % 3 != 0 ? Open.PerUnit(x.Price, x.Id % 3) : -1, x.Stock ?? Open.Halved(x.Id)))),
        ("behind a filter", "SELECT per_unit(Price, Id % 3) FROM items WHERE Id % 3 <> 0 ORDER BY Id", static () => Items.Where(static x => x.Id % 3 != 0).Select(static x => Open.PerUnit(x.Price, x.Id % 3))),
        ("without a table", "SELECT band(5), taxed(1)", static () => (object?)(((string, double)[])[("low", Open.Taxed(1))])),
        ("for each item of a list", "SELECT list_sum(list_transform([Id, 2], x -> same_long(x) * 2)) FROM items ORDER BY Id", static () => Items.Select(static x => (decimal)((x.Id + 2) * 2))),
        ("in a join and a subquery", "SELECT a.Id FROM items a JOIN items b ON band(a.Price) = band(b.Price) AND a.Id = b.Id + 1 WHERE a.Id IN (SELECT halved(Stock) FROM items) ORDER BY 1",
            static () => Items.Skip(1).Where(static x => Open.Band(x.Price) == Open.Band(x.Price - 0.75) && Items.Any(y => Open.Halved(y.Stock) == x.Id)).Select(static x => x.Id)),
        ("a group's values", "SELECT Id % 7 AS k, at_rank(list(Price), 0.9), folded(list(Id ORDER BY Id DESC)), of_list(list(Id ORDER BY Id) FILTER (IsOpen)), at_rank(array_agg(Id), 0.5) FROM items GROUP BY k ORDER BY k",
            static () => ByKey(static g => (g.Key, Several.AtRank([.. g.Select(static x => x.Price)], 0.9), Several.Folded([.. g.Select(static x => x.Id).Reverse()]), Several.OfList([.. g.Where(static x => x.IsOpen).Select(static x => x.Id)]), Several.AtRank([.. g.Select(static x => (double)x.Id)], 0.5)))),
        ("a group's values of several types", "SELECT both(list(Price ORDER BY Id), list(Stock ORDER BY Id), 2), moments(list(At ORDER BY Id), list(Day ORDER BY Id), list(Took ORDER BY Id)), kinds(list(Letter ORDER BY Id), list(IsOpen), list(\"Key\" ORDER BY Id), list(Cost)), "
            + "grades(list(Grade), list(Maybe)), texts(list(Note ORDER BY Id), '+') FROM items GROUP BY Id % 7 ORDER BY Id % 7",
            static () => ByKey(static g => (Several.Both([.. g.Select(static x => x.Price)], [.. g.Select(static x => x.Stock)], 2), Several.Moments([.. g.Select(static x => x.At)], [.. g.Select(static x => x.Day)], [.. g.Select(static x => x.Took)]),
                Several.Kinds([.. g.Select(static x => x.Letter)], [.. g.Select(static x => x.IsOpen)], [.. g.Select(static x => x.Key)], [.. g.Select(static x => x.Cost)]), Several.Grades([.. g.Select(static x => x.Grade)], [.. g.Select(static x => x.Maybe)]), Several.Texts(g.Select(static x => x.Note), "+")))),
        ("all the rows' values, tested", "SELECT folded(list(Id ORDER BY Id)) FROM items HAVING at_rank(list(Price), 0.5) > 5", static () => (object?)(int[])[Several.Folded([.. Items.Select(static x => x.Id)])]),
        ("a partition's values", "SELECT Id, at_rank(list(Price) OVER (PARTITION BY Id % 7), 0.5) FROM items ORDER BY Id", static () => Items.Select(static x => (x.Id, Several.AtRank([.. Items.Where(y => y.Id % 7 == x.Id % 7).Select(static y => y.Price)], 0.5)))),
        ("lists of a row, written out, of a subquery", "SELECT tags(Tags), folded([Id, 2, 3]), at_rank([1, 2.5, Id], 1), folded([]), grades(['High', 'Low'], [NULL, 'High']), folded((SELECT list(b.Id ORDER BY b.Id) FROM items b WHERE b.Id < 5)) FROM items ORDER BY Id",
            static () => Items.Select(static x => (Several.Tags(x.Tags), Several.Folded([x.Id, 2, 3]), Math.Max(2.5, x.Id), 17, 801, Several.Folded([0, 1, 2, 3, 4])))),
        ("a group's objects, by their members' names", "SELECT weeks(list({'step': Id, 'quantity': Price} ORDER BY Id), 3000), weeks(list({'Quantity': Id, 'other': Name, 'Step': Small} ORDER BY Id), 9000), marked(list({'Name': Name, 'Stock': Stock, 'Grade': Grade, 'Day': Day} ORDER BY Id)) FROM items GROUP BY Id % 7 ORDER BY Id % 7",
            static () => ByKey(static g => (Several.Weeks([.. g.Select(static x => new Week(x.Id, x.Price))], 3000), Several.Weeks([.. g.Select(static x => new Week(x.Small, x.Id))], 9000), Several.Marked(g.Select(static x => new Mark(x.Name, x.Stock, x.Grade, x.Day)))))),
        ("a group's rows", "SELECT weeks(list(w ORDER BY step), 3000), folded(list_transform(list(w ORDER BY step), x -> x.step)), weeks(list(w ORDER BY step) FILTER (step > 100), 3000) FROM (SELECT Name, Price AS quantity, Id AS step FROM items) w GROUP BY step % 7 ORDER BY step % 7",
            static () => ByKey(static g => (Several.Weeks([.. g.Select(static x => new Week(x.Id, x.Price))], 3000), Several.Folded([.. g.Select(static x => x.Id)]), Several.Weeks([.. g.Where(static x => x.Id > 100).Select(static x => new Week(x.Id, x.Price))], 3000)))),
        ("objects with a UUID, given and got", "SELECT least_key(l).\"Key\", least_key(l).customerid, least_key(l).Grade, array_to_string(list_transform(list_slice(keys(l), 1, 3), k -> k::VARCHAR), ' ') FROM (SELECT Id % 7 AS k, list({'key': \"Key\", 'customer_id': Id, 'grade': Maybe} ORDER BY Id) AS l FROM items GROUP BY 1) ORDER BY k",
            static () => ByKey(static g => (Keyed?[])[LeastKey([.. g.Select(static x => new Keyed(x.Key, x.Id, x.Maybe))])] is [var least] ? (least?.Key, least?.CustomerId, least?.Grade?.ToString(), string.Join(' ', g.Take(3).Select(static x => x.Key))) : default)),
        ("an object given, its members", "SELECT halves(Id).A, halves(Id).b * 2, (halves(Id)).a + halves(Id).B FROM items WHERE halves(Id).a % 3 <> 0 ORDER BY Id", static () => Items.Where(static x => x.Id / 2 % 3 != 0).Select(static x => (x.Id / 2, (x.Id - x.Id / 2) * 2, x.Id))),
        ("an object or null of a group", "SELECT last_mark(l).Name, last_mark(l).Stock, last_mark(l).Grade = 'High', last_mark(l).Day, last_mark(l) IS NULL, summed(w).quantity FROM (SELECT Id % 900 AS k, list({'name': Name, 'stock': Stock, 'grade': Grade, 'day': Day} ORDER BY Id) AS l, list({'step': 1, 'quantity': Id}) AS w FROM items GROUP BY 1) ORDER BY k",
            static () => Items.GroupBy(static x => x.Id % 900).Select(static g => (Last: g.Last(), IsNone: g.Count() % 3 == 0, Sum: (double)g.Sum(static x => x.Id)))
                .Select(static g => g.IsNone ? (null as string, null as int?, null as bool?, null as DateOnly?, true, g.Sum) : (g.Last.Name, g.Last.Stock, g.Last.Grade == Grade.High, g.Last.Day, false, g.Sum))),
        ("several values given", "SELECT upto(Id), list_sum(running([Price, 1, 2])), both_grades(Grade), len(upto(Id)), list_contains(both_grades(Grade), 'High') FROM items ORDER BY Id",
            static () => Items.Select(static x => (Several.Upto(x.Id), Several.Running([x.Price, 1, 2]).Sum(), Several.BothGrades(x.Grade).Select(static g => g.ToString()), (uint)Several.Upto(x.Id).Count(), true))),
        ("in FROM, objects of a group", "SELECT s.k, u.Step, u.quantity FROM (SELECT Id % 90 AS k, list(w ORDER BY Id) AS wants FROM (SELECT Id, Id AS step, Price AS quantity FROM items) w GROUP BY 1) s, unmet(s.wants, 50000) u WHERE u.step % 7 <> 0 ORDER BY 1, 2",
            static () => Items.GroupBy(static x => x.Id % 90).OrderBy(static g => g.Key).SelectMany(static g => Several.Unmet([.. g.Select(static x => new Week(x.Id, x.Price))], 50000), static (g, u) => (g.Key, u.Step, u.Quantity)).Where(static r => r.Step % 7 != 0)),
        ("in FROM, objects with every type, rows without any kept", "SELECT i.Id, m.*, m.Grade = 'High', n FROM items i LEFT JOIN marks(i.Id, i.Name) WITH ORDINALITY AS m(name, stock, grade, day, n) ON TRUE ORDER BY i.Id, n",
            static () => Items.SelectMany(static x => Several.Marks(x.Id, x.Name).Index().Select(static m => ((int Index, Mark? Item)?)m).DefaultIfEmpty(), static (x, m) => (x.Id, m?.Item?.Name, m?.Item?.Stock, m?.Item?.Grade.ToString(), m?.Item?.Day, m?.Index + 1, m is null ? (bool?)null : m.Value.Item!.Grade == Grade.High, m?.Index + 1))),
        ("in FROM, single values", "SELECT i.Id, u, v.value * 2, w FROM items i, upto(i.Id) u CROSS JOIN upto(u) v(value) JOIN LATERAL (SELECT max(o) AS w FROM upto(v.value) o) q ON TRUE ORDER BY 1, 2, 3",
            static () => from x in Items from u in Several.Upto(x.Id) from v in Several.Upto(u) select (x.Id, u, v * 2, Several.Upto(v).Select(static o => (int?)o).Max())),
        ("in FROM, of the text's own values", "SELECT * FROM unmet([{'step': 1, 'quantity': 5}, {'step': 2, 'quantity': 3.5}], 6) UNION ALL SELECT u, count(*) FROM upto(7) u JOIN items i ON i.Id = u GROUP BY u ORDER BY 1",
            static () => (object?)(((int, double)[])[(2, 2.5), (70, 1), (71, 1), (72, 1)])),
        ("in FROM, grouped and in EXISTS", "SELECT u.step % 4 AS s, count(*), sum(u.quantity) > 0 FROM items i, unmet([{'step': i.Id, 'quantity': i.Price}], 1000) u WHERE EXISTS (SELECT 1 FROM upto(i.Id) o WHERE o > 0) GROUP BY s ORDER BY s",
            static () => Items.Where(static x => x.Id % 4 != 0 && x.Price > 1000).GroupBy(static x => x.Id % 4).OrderBy(static g => g.Key).Select(static g => (g.Key, g.LongCount(), true))),
        ("several values given, as rows", "SELECT Id, unnest(upto(Id)) FROM items ORDER BY 1, 2", static () => Items.SelectMany(static x => Several.Upto(x.Id), static (x, i) => (x.Id, i))),
    ];

    private static IEnumerable<T> ByKey<T>(Func<IGrouping<int, Item>, T> value) => Items.GroupBy(static x => x.Id % 7).OrderBy(static g => g.Key).Select(value);
}
