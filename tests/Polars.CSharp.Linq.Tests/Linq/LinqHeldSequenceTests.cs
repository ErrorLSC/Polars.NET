using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Results that hold a sequence nothing lists (the matches of a GroupJoin, the rows of a group), and lists of whole objects in a
/// correlated subquery: lists the engine makes. Compared with LINQ to Objects.
/// </summary>
public class LinqHeldSequenceTests
{
    private record Buyer(int Id, string Name);
    private record Sale(int Id, int BuyerId, string Item, int? Units);
    private record Bought(string Name, IEnumerable<int> Ids);

    private static readonly Buyer[] Buyers = [new(1, "ann"), new(2, "bob"), new(3, null), new(4, "dee")];

    private static readonly Sale[] Sales =
        [new(10, 2, "pen", 3), new(11, 1, null, null), new(12, 2, "ink", 1), new(13, 9, "pen", 5), new(14, 1, "cup", 2), new(15, 3, null, null), new(16, 2, "pen", null)];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        Buyer or Sale => value.ToString(),
        ITuple t => $"({string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        _ when value.GetType().Namespace == "System" => value.ToString(),
        _ => $"{{{string.Join(",", value.GetType().GetProperties().Where(p => p.Name != "EqualityContract").Select(p => Text(p.GetValue(value))))}}}",
    };

    private static void SameInEngine<T>(Func<IQueryable<Buyer>, IQueryable<Sale>, IQueryable<T>> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var buyers = DataFrame.From<Buyer>(Buyers);
        using var sales = DataFrame.From<Sale>(Sales);
        IQueryable<T> inEngine = query(buyers.AsQueryable<Buyer>(), sales.AsQueryable<Sale>());
        string plan = inEngine.Explain();
        Assert.True(plan.Contains("100% Native Pushdown"), $"{shape}\n{plan}");
        string expected = Text(query(Buyers.AsQueryable(), Sales.AsQueryable())), actual = Text(inEngine);
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    [Fact]
    public void The_matches_of_a_group_join()
    {
        SameInEngine((b, s) => b.GroupJoin(s, x => x.Id, y => y.BuyerId, (x, ys) => new { x, ys }));
        SameInEngine((b, s) => b.GroupJoin(s, x => x.Id, y => y.BuyerId, (x, ys) => new { x.Name, Ids = ys.Select(y => y.Id) }));
        SameInEngine((b, s) => b.GroupJoin(s, x => x.Id, y => y.BuyerId, (x, ys) => new Bought(x.Name, ys.Where(y => y.Units != null).Select(y => y.Id))));
        SameInEngine((b, s) => b.GroupJoin(s, x => x.Id, y => y.BuyerId, (x, ys) => new { x, ys }).Where(r => r.ys.Any()).OrderByDescending(r => r.x.Id).Take(2));
        SameInEngine((b, s) => from x in b join y in s on x.Id equals y.BuyerId into ys where x.Id > 1 select new { x.Id, Parts = ys.OrderBy(y => y.Item).ThenBy(y => y.Id).Select(y => new { y.Id, y.Item }) });
    }

    [Fact]
    public void The_rows_of_a_group()
    {
        SameInEngine((_, s) => s.GroupBy(y => y.BuyerId).Select(g => new { g.Key, Ids = g.Select(y => y.Id) }).OrderBy(r => r.Key));
        SameInEngine((_, s) => s.GroupBy(y => y.BuyerId, (key, rows) => new { key, rows }).OrderBy(r => r.key));
        SameInEngine((_, s) => s.GroupBy(y => y.BuyerId).Select(g => new { g.Key, N = g.Count(), Last = g.OrderByDescending(y => y.Id).Take(2) }).OrderBy(r => r.Key));
    }

    [Fact]
    public void Lists_of_objects_in_a_correlated_subquery()
    {
        SameInEngine((b, s) => b.Select(x => new { x.Id, All = s.Where(y => y.BuyerId == x.Id).ToList() }));
        SameInEngine((b, s) => b.Select(x => new { x.Id, Parts = s.Where(y => y.BuyerId == x.Id).Select(y => new { y.Item, y.Units }).ToArray() }));
    }

    [Fact]
    public void One_group_chosen()
    {
        using var sales = DataFrame.From<Sale>(Sales);
        IQueryable<Sale> rows = sales.AsQueryable<Sale>();
        Assert.Equal(Sales.Where(y => y.BuyerId == 2), rows.GroupBy(y => y.BuyerId).MaxBy(g => g.Count()));
        Assert.Equal(Sales.Where(y => y.BuyerId == 1), rows.GroupBy(y => y.BuyerId).First(g => g.Any(y => y.Item == "cup")));
        // A null key is the least only where every key is one.
        Assert.Equal("cup", rows.GroupBy(y => y.Item).MinBy(g => g.Key)!.Key);
        Assert.Null(rows.GroupBy(y => y.BuyerId).FirstOrDefault(g => g.Key > 100));
    }
}
