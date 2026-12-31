using Kaminari.Linq;
using Kaminari.Linq.Windows;
using static Kaminari.Tests.UserMethods;

namespace Kaminari.Tests;

/// <summary>
/// Methods that go from row to row with a state (<c>Window.Scan</c>, and <c>OVER</c> in SQL), beside loops over the same rows: compiled at run time in Kaminari.Tests, which has no generated
/// code, and by generated code, under the JIT and Native AOT, in Kaminari.Aot.Tests.
/// </summary>
internal static class Scans
{
    public record struct Stock(double Left, int Waiting);

    public sealed record Order(string Name, double Quantity, Grade? Grade);

    /// <summary>What an order brings a position to that a need takes from: in whole lots.</summary>
    public static double Ordered(ref double position, double need, int lot)
    {
        position -= need;
        double quantity = position < 0 ? Math.Ceiling(-position / lot) * lot : 0;
        position += quantity;
        return quantity;
    }

    public static Stock Balance(ref Stock stock, double need) =>
        stock = stock.Left < need ? stock with { Waiting = stock.Waiting + 1 } : stock with { Left = stock.Left - need };

    public static string? Joined(ref string? before, string name, int? stock)
    {
        before = $"{before}{name.Length}/{stock},";
        if (before.Length > 60) before = null;
        return stock is null ? null : before;
    }

    public struct Seen
    {
        public string? Name { get; set; }
        public Grade Grade { get; set; }
        public int? Times { get; set; }
    }

    public static string See(ref Seen seen, Grade? now)
    {
        (seen.Times, seen.Grade) = ((seen.Times ?? 0) + 1, now ?? seen.Grade);
        return $"{seen.Name} {seen.Grade} {seen.Times}";
    }

    public static bool Turns(ref bool isOn, bool isOpen) => isOn ^= isOpen;

    public static Order? Named(ref int count, string name, Grade grade) => ++count % 5 == 0 ? null : new(name, count, count % 3 == 0 ? null : grade);

    public static int[] Last(ref int before, int id)
    {
        int[] both = [before, id];
        before = id;
        return both;
    }

    public static Grade Other(ref Grade grade, DateOnly day) => grade = day.Day % 3 == 0 ? grade : grade == Grade.Low ? Grade.High : Grade.Low;

    public static decimal Spent(ref decimal left, decimal cost) => left = left > cost ? left - cost : 1000;

    public static long Known(ref long sum, int stock) => sum += stock;

    public static Guid Mixed(ref Guid key, Guid other) => key = new([.. key.ToByteArray().Zip(other.ToByteArray(), static (a, b) => (byte)(a ^ b))]);

    public static double Many(ref double sum, double a, int b, long c, float d, short e, byte f, double? g, char h) => sum = sum / 2 + a + b + c + d + e + f + (g ?? 0) + h;

    public static double PerUnit(ref double sum, int stock) => stock == 0 ? throw new InvalidOperationException("no stock at all") : sum += 1.0 / stock;

    /// <summary>What <paramref name="step"/> gives the items, of each group of <paramref name="key"/> in the order of <paramref name="by"/>, in the order of their numbers.</summary>
    private static T[] Each<TKey, TBy, TState, T>(Func<Item, TKey> key, Func<Item, TBy> by, Func<Item, TState> seed, Step<TState, T> step) where TKey : notnull
    {
        T[] all = new T[Items.Length];
        foreach (var group in Items.GroupBy(key))
        {
            Item[] rows = [.. group.OrderBy(by).ThenBy(static x => x.Id)];
            TState state = seed(rows[0]);
            foreach (Item row in rows) all[row.Id] = step(ref state, row);
        }
        return all;
    }

    private delegate T Step<TState, out T>(ref TState state, Item row);

    /// <summary>A query of LINQ, one of SQL that says the same (null: none does), and what loops give.</summary>
    public static readonly (string Name, Func<IQueryable<Item>, object?> Query, string? Sql, Func<object?> Expected)[] Queries =
    [
        ("a state apart from the result", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(x.Price, Ordered, x.Price / 3, 5 + x.Id % 7).Over(Window.PartitionBy(x.Id % 7).OrderByDescending(x.Id))),
            "SELECT ordered(Price, Price / 3, 5 + Id % 7) OVER (PARTITION BY Id % 7 ORDER BY Id DESC) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 7, static x => -x.Id, static x => x.Price, static (ref double s, Item x) => Ordered(ref s, x.Price / 3, 5 + x.Id % 7))),
        ("many partitions, more rows than a block in one", static q => q.OrderBy(static x => x.Id).Select(static x => new { x.Id, A = Window.Scan(x.Price, Ordered, 2.0, 3).Over(Window.PartitionBy(x.Id < 3000 ? 0 : x.Id).OrderBy(x.Id)) }).Select(static x => x.A),
            "SELECT ordered(Price, 2, 3) OVER (PARTITION BY CASE WHEN Id < 3000 THEN 0 ELSE Id END ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Id < 3000 ? 0 : x.Id, static x => x.Id, static x => x.Price, static (ref double s, Item x) => Ordered(ref s, 2, 3))),
        ("a state of several values, read by its members", static q => q.OrderBy(static x => x.Id).Select(static x => new { x, S = Window.Scan(new Stock(x.Price, x.Id), Balance, x.Id % 50.0).Over(Window.PartitionBy(x.Letter).OrderBy(x.Day).ThenBy(x.Id)) }).Select(static x => new Tuple<double, int>(x.S.Left, x.S.Waiting)),
            null, static () => Each(static x => x.Letter, static x => x.Day, static x => new Stock(x.Price, x.Id), static (ref Stock s, Item x) => Balance(ref s, x.Id % 50)).Select(static s => new Tuple<double, int>(s.Left, s.Waiting))),
        ("a state of a text and an enum", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(new Seen { Name = x.Name, Grade = x.Grade }, See, x.Maybe).Over(Window.PartitionBy(x.Tiny).OrderBy(x.Id))),
            null, static () => Each(static x => x.Tiny, static x => x.Id, static x => new Seen { Name = x.Name, Grade = x.Grade }, static (ref Seen s, Item x) => See(ref s, x.Maybe))),
        ("the member alone", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(new Stock(1000, 0), Balance, x.Price).Over(Window.PartitionBy(x.Small).OrderBy(x.Id)).Left),
            "SELECT (balance({'Left': 1000, 'Waiting': 0}, Price) OVER (PARTITION BY Small ORDER BY Id)).\"Left\" FROM items ORDER BY Id",
            static () => Each(static x => x.Small, static x => x.Id, static _ => new Stock(1000, 0), static (ref Stock s, Item x) => Balance(ref s, x.Price).Left)),
        ("texts and nulls", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(x.Note, Scans.Joined, x.Name, x.Stock).Over(Window.PartitionBy(x.Tiny).OrderBy(x.Id))),
            "SELECT joined_all(Note, Name, Stock) OVER (PARTITION BY Tiny ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Tiny, static x => x.Id, static x => x.Note, static (ref string? s, Item x) => Joined(ref s, x.Name, x.Stock))),
        ("booleans", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(true, Turns, x.Id % 3 == 0).Over(Window.PartitionBy(x.Id % 11).OrderBy(x.Id))),
            "SELECT turns(TRUE, Id % 3 = 0) OVER (PARTITION BY Id % 11 ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 11, static x => x.Id, static _ => true, static (ref bool s, Item x) => Turns(ref s, x.Id % 3 == 0))),
        ("objects, some null", static q => q.OrderBy(static x => x.Id).Select(static x => new { O = Window.Scan(x.Id % 2, Named, x.Name, x.Grade).Over(Window.PartitionBy(x.Id % 13).OrderBy(x.Id)) }).Select(static x => new Tuple<string?, double?>(x.O!.Name, x.O.Quantity)),
            null, static () => Each(static x => x.Id % 13, static x => x.Id, static x => x.Id % 2, static (ref int s, Item x) => Named(ref s, x.Name, x.Grade)).Select(static o => new Tuple<string?, double?>(o?.Name, o?.Quantity))),
        ("several values", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(-1, Last, x.Id).Over(Window.PartitionBy(x.Id % 9).OrderBy(x.Id)).Sum()),
            "SELECT list_sum(last_two(-1, Id) OVER (PARTITION BY Id % 9 ORDER BY Id)) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 9, static x => x.Id, static _ => -1, static (ref int s, Item x) => Last(ref s, x.Id).Sum())),
        ("enums", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(x.Grade, Other, x.Day).Over(Window.PartitionBy(x.Id % 9).OrderBy(x.Id))),
            "SELECT other_grade(Grade, Day) OVER (PARTITION BY Id % 9 ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 9, static x => x.Id, static x => x.Grade, static (ref Grade s, Item x) => Other(ref s, x.Day))),
        ("decimals", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(500m, Spent, x.Cost).Over(Window.PartitionBy(x.Id % 9).OrderBy(x.Id))),
            "SELECT spent(500, Cost) OVER (PARTITION BY Id % 9 ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 9, static x => x.Id, static _ => 500m, static (ref decimal s, Item x) => Spent(ref s, x.Cost))),
        ("UUIDs", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(x.Key, Mixed, x.Key).Over(Window.PartitionBy(x.Id % 9).OrderBy(x.Id))),
            "SELECT mixed_keys(\"Key\", \"Key\") OVER (PARTITION BY Id % 9 ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 9, static x => x.Id, static x => x.Key, static (ref Guid s, Item x) => Mixed(ref s, x.Key))),
        ("eight values", static q => q.OrderBy(static x => x.Id).Select(static x => Window.Scan(0.0, Many, x.Price, x.Id, x.Big, x.Rate, x.Small, x.Tiny, x.Weight, x.Letter).Over(Window.PartitionBy(x.Id % 9).OrderBy(x.Id))),
            "SELECT many(0, Price, Id, Big, Rate, Small, Tiny, Weight, Letter) OVER (PARTITION BY Id % 9 ORDER BY Id) FROM items ORDER BY Id",
            static () => Each(static x => x.Id % 9, static x => x.Id, static _ => 0.0, static (ref double s, Item x) => Many(ref s, x.Price, x.Id, x.Big, x.Rate, x.Small, x.Tiny, x.Weight, x.Letter))),
        ("over all rows, of another window, within an expression and in a filter", static q => q.Select(static x => new { x.Id, V = Window.Scan(0.0, Ordered, x.Price.Average().Over(x.Id % 7), 3).Over(Window.OrderBy(x.Id)) + 1 }).Where(static x => x.V > 1 && x.Id % 2 == 0).OrderBy(static x => x.Id).Select(static x => x.V),
            "SELECT V FROM (SELECT Id, ordered(0, m, 3) OVER (ORDER BY Id) + 1 AS V FROM (SELECT Id, avg(Price) OVER (PARTITION BY Id % 7) AS m FROM items)) WHERE V > 1 AND Id % 2 = 0 ORDER BY Id",
            static () =>
            {
                double[] means = [.. Enumerable.Range(0, 7).Select(static k => Items.Where(x => x.Id % 7 == k).Average(static x => x.Price))];
                return Each(static _ => 0, static x => x.Id, static _ => 0.0, (ref double s, Item x) => Ordered(ref s, means[x.Id % 7], 3) + 1).Where(static (v, id) => v > 1 && id % 2 == 0);
            }),
        ("on groups", static q => q.GroupBy(static x => x.Id % 40).Select(static g => new { g.Key, Total = g.Sum(static x => x.Price) }).OrderBy(static g => g.Key).Select(static g => Window.Scan(100.0, Ordered, g.Total, 1000).Over(Window.PartitionBy(g.Key % 4).OrderBy(g.Key))),
            "SELECT ordered(100, sum(Price), 1000) OVER (PARTITION BY Id % 40 % 4 ORDER BY Id % 40) FROM items GROUP BY Id % 40 ORDER BY Id % 40",
            static () =>
            {
                double[] totals = [.. Enumerable.Range(0, 40).Select(static k => Items.Where(x => x.Id % 40 == k).Sum(static x => x.Price))];
                double[] states = [100, 100, 100, 100];
                return totals.Select((t, k) => Ordered(ref states[k % 4], t, 1000)).ToArray();
            }),
    ];

    /// <summary>The rows, a value each, that a query of SQL gives.</summary>
    public static List<object?> Run(string sql)
    {
        using System.Data.Common.DbDataReader reader = Catalog().Query(sql).ToDataReader();
        List<object?> rows = [];
        while (reader.Read()) rows.Add(reader.IsDBNull(0) ? null : reader.GetValue(0));
        return rows;
    }

    /// <summary>What loops give as SQL has it: an enum is its name.</summary>
    public static object? InSql(object? expected) => expected is Grade[] grades ? grades.Select(static g => g.ToString()) : expected;

    /// <summary>The functions <see cref="Queries"/> call in SQL.</summary>
    public static Kaminari.Sql.SqlCatalog Catalog()
    {
        Kaminari.Sql.SqlCatalog catalog = new();
        catalog.Add("items", Items.AsQuery());
        catalog.AddFunction("ordered", Ordered);
        catalog.AddFunction("balance", Balance);
        catalog.AddFunction("joined_all", Joined);
        catalog.AddFunction("turns", Turns);
        catalog.AddFunction("last_two", Last);
        catalog.AddFunction("other_grade", Other);
        catalog.AddFunction("spent", Spent);
        catalog.AddFunction("known", Known);
        catalog.AddFunction("mixed_keys", Mixed);
        catalog.AddFunction("many", Many);
        catalog.AddFunction("per_unit", PerUnit);
        return catalog;
    }
}
