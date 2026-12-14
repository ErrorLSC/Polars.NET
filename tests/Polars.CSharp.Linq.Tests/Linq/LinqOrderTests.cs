using System.Collections;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record OrRow(int Id, string Name, int V, int? Opt);

/// <summary>
/// Orderings, against LINQ to Objects: an OrderBy after another orders all rows again (it was taken for a ThenBy), and a
/// SelectMany over the elements of each group applies its operators in their order.
/// </summary>
public class LinqOrderTests
{
    private static readonly OrRow[] Rows =
    [
        new(1, "c", 10, null), new(2, "b", 20, 1), new(3, "a", 5, null), new(4, "d", 7, 2),
        new(5, "c", 1, 1), new(6, "a", 5, 2), new(7, "e", 5, null), new(8, "c", 3, 2),
    ];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        IEnumerable e => "[" + string.Join(" ", e.Cast<object>().Select(Text)) + "]",
        _ => value.GetType().GetProperties() is { Length: > 0 } members && value is not DateTime
            ? "{" + string.Join(", ", members.Select(m => Text(m.GetValue(value)))) + "}"
            : value.ToString(),
    };

    private static void AssertSame<T>(Func<IQueryable<OrRow>, IQueryable<T>> query)
    {
        using var df = DataFrame.From<OrRow>(Rows);
        Assert.Equal(Text(query(Rows.AsQueryable())), Text(query(df.AsQueryable<OrRow>())));
    }

    private static void AssertRefused<T>(Func<IQueryable<OrRow>, IQueryable<T>> query)
    {
        using var df = DataFrame.From<OrRow>(Rows);
        Assert.Contains("PushdownException", Assert.ThrowsAny<Exception>(() => query(df.AsQueryable<OrRow>()).ToList()).GetType().Name);
    }

    [Fact]
    public void OrderBy_After_OrderBy_Orders_Again()
    {
        AssertSame(q => q.OrderByDescending(x => x.Id).OrderBy(x => x.V % 2));
        AssertSame(q => q.OrderBy(x => x.V % 2).ThenByDescending(x => x.Id).OrderBy(x => x.Opt));
        AssertSame(q => q.OrderBy(x => x.Name).OrderBy(x => x.V % 2).ThenByDescending(x => x.Id).Take(5));
        AssertSame(q => q.OrderByDescending(x => x.Id).OrderBy(x => x.V % 3).OrderByDescending(x => x.Opt));
        AssertSame(q => q.Select(x => x.V).OrderDescending().Order());
        // Steps between them that leave no stage of their own.
        AssertSame(q => q.OrderByDescending(x => x.Id).Select(x => x).OrderBy(x => x.V % 2));
        AssertSame(q => q.OrderByDescending(x => x.Id).Cast<OrRow>().OrderBy(x => x.V % 2));
    }

    [Fact]
    public void A_Null_Check_Joins_Only_Its_Own_ThenBy()
    {
        AssertSame(q => q.OrderBy(x => x.Opt == null).ThenBy(x => x.Opt));
        AssertSame(q => q.OrderByDescending(x => x.Id).OrderBy(x => x.Opt == null).ThenBy(x => x.Opt));
        AssertSame(q => q.OrderBy(x => x.Opt == null).OrderBy(x => x.Opt));
        AssertSame(q => q.OrderBy(x => x.Opt).OrderBy(x => x.Opt == null));
    }

    [Fact]
    public void OrderBy_After_OrderBy_Over_Groups_And_Inside_Them()
    {
        AssertSame(q => q.GroupBy(x => x.Name).OrderByDescending(g => g.Key).OrderBy(g => g.Count()).Select(g => g.Key));
        AssertSame(q => q.GroupBy(x => x.Name).OrderBy(g => g.Sum(x => x.V)).ThenBy(g => g.Key).OrderByDescending(g => g.Count()).Select(g => new { g.Key, N = g.Count() }));
        AssertSame(q => q.GroupBy(x => x.V % 2).Select(g => new { g.Key, L = g.OrderByDescending(x => x.Id).OrderBy(x => x.Opt).Select(x => x.Id).ToList() }));
        AssertSame(q => q.GroupBy(x => x.V % 2).Select(g => new { g.Key, L = g.OrderByDescending(x => x.Name).OrderBy(x => x.Opt).ThenBy(x => x.Id).Select(x => x.Id).ToList() }));
        AssertSame(q => q.GroupBy(x => x.V % 2).Select(g => new { g.Key, F = g.OrderByDescending(x => x.Id).OrderBy(x => x.Opt).First().Id }));
        AssertSame(q => q.Select(y => new { y.Id, F = q.Where(x => x.Name == y.Name).OrderByDescending(x => x.Id).OrderBy(x => x.V % 2).Select(x => x.Id).FirstOrDefault() }));
    }

    [Fact]
    public void Elements_Of_Each_Group_In_Order()
    {
        AssertSame(q => q.GroupBy(x => x.Name).SelectMany(g => g));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.Take(2)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderByDescending(x => x.V).Take(2)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.V).ThenByDescending(x => x.Id).Take(3)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderByDescending(x => x.Id).OrderBy(x => x.Opt).Take(3)));
        // Rows with a null key have a place too.
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.Opt).Take(1)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderByDescending(x => x.Opt).Skip(1)));
        AssertSame(q => q.GroupBy(x => x.Opt).SelectMany(g => g.OrderByDescending(x => x.V).Take(1), (g, x) => new { g.Key, x.Id }));
    }

    [Fact]
    public void Operators_Over_A_Group_Run_In_Their_Order()
    {
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.Take(3).Where(x => x.Id > 3)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.Take(3).OrderByDescending(x => x.V).Take(2)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.Where(x => x.Id != 4).SkipLast(1)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.V).TakeLast(2)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.V).ToList().Skip(1).Take(2)));
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.V).Select(x => x.Id).Take(2)));
    }

    [Fact]
    public void Results_Read_The_Element_And_The_Key()
    {
        AssertSame(q => from g in q.GroupBy(x => x.V % 2) from x in g.OrderByDescending(x => x.V).Take(2) select new { g.Key, x.Id });
        AssertSame(q => from g in q.GroupBy(x => new { x.Name, P = x.V % 2 }) from x in g.OrderByDescending(x => x.V).Take(1) select new { g.Key.Name, g.Key.P, x.Id });
        AssertSame(q => from g in q.GroupBy(x => x.V % 2) from x in g.OrderByDescending(x => x.V).Take(3) where x.Id > 1 orderby g.Key, x.Id descending select new { g.Key, x.Id });
        AssertSame(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.V).Select(x => new { W = x.Id * 2 }).Take(2), (g, t) => new { g.Key, t.W }));
        AssertSame(q => (from x in q join y in q on x.Name equals y.Name select new { x, y }).GroupBy(t => t.y.Id).SelectMany(g => g.OrderByDescending(t => t.x.Id).Take(1)).Select(t => new { A = t.x.Id, B = t.y.Id }));
    }

    [Fact]
    public void Elements_The_GroupBy_Selects()
    {
        AssertSame(q => q.GroupBy(x => x.V % 2, x => x.Id).SelectMany(g => g.Take(2)));
        AssertSame(q => q.GroupBy(x => x.V % 2, x => x.V * 2).SelectMany(g => g.Where(v => v > 4).OrderByDescending(v => v).Take(2), (g, v) => new { g.Key, v }));
        AssertSame(q => q.GroupBy(x => x.V % 2, x => x.V).SelectMany(g => g.OrderBy(v => v).Select(v => v + 1)));
        AssertSame(q => q.GroupBy(x => x.V % 2, x => new { x.Id, W = x.V * 2 }).SelectMany(g => g.Skip(1), (g, t) => new { g.Key, t.W }));
        AssertSame(q => q.GroupJoin(q, x => x.Id, y => y.V, (x, g) => new { x.Id, g }).SelectMany(t => t.g.DefaultIfEmpty(), (t, y) => new { t.Id, V = y == null ? -1 : y.Id }));
    }

    /// <summary>What a plan would have to leave out is refused, not left out.</summary>
    [Fact]
    public void Other_Sequences_Over_A_Group_Are_Refused()
    {
        AssertRefused(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.OrderBy(x => x.Name, StringComparer.OrdinalIgnoreCase).Take(1)));
        AssertRefused(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.Reverse().Take(1)));
        AssertRefused(q => q.GroupBy(x => x.V % 2, x => new { x.Id, W = x.V * 2 }).SelectMany(g => g.OrderBy(t => t.W).Take(2)));
        AssertRefused(q => q.GroupBy(x => x.V % 2).SelectMany(g => g.Where(x => g.Any(y => y.V > x.V))));
    }

    /// <summary>Orderings and slices at random, over the rows and over the elements of each group.</summary>
    [Fact]
    public void Random_Orders_Match_Linq_To_Objects()
    {
        var random = new Random(20261215);
        string[] names = ["a", "b", "c", "d"];
        for (int round = 0; round < 200; round++)
        {
            OrRow[] data = [.. Enumerable.Range(0, random.Next(1, 25)).Select(i => new OrRow(i, names[random.Next(names.Length)], random.Next(-5, 6), random.Next(3) == 0 ? null : random.Next(3)))];
            using var df = DataFrame.From<OrRow>(data);
            int seed = random.Next();
            // Over the elements, the same shapes are lambdas: one of a few, by the round.
            Func<IQueryable<OrRow>, IQueryable<OrRow>> query = (round % 6) switch
            {
                0 => q => q.GroupBy(x => x.Name).SelectMany(g => g.OrderBy(x => x.Opt).ThenByDescending(x => x.V).Skip(1).Take(3)),
                1 => q => q.GroupBy(x => x.Opt).SelectMany(g => g.OrderByDescending(x => x.Opt).OrderByDescending(x => x.V).ThenBy(x => x.Name).Take(2)),
                2 => q => Chain(q, new Random(seed)).GroupBy(x => x.Name).SelectMany(g => g.SkipLast(1).OrderBy(x => x.V).TakeLast(2)),
                _ => q => Chain(q, new Random(seed)),
            };
            Assert.True(Text(query(data.AsQueryable())) == Text(query(df.AsQueryable<OrRow>())), $"round {round}: {query(data.AsQueryable()).Expression}");
        }

        static IQueryable<OrRow> Chain(IQueryable<OrRow> rows, Random random)
        {
            for (int count = random.Next(1, 5); count > 0; count--)
            {
                int n = random.Next(1, 12);
                rows = random.Next(7) switch
                {
                    0 => rows.OrderBy(x => x.Name),
                    1 => rows.OrderByDescending(x => x.Opt).ThenBy(x => x.V),
                    2 => rows.OrderBy(x => x.V),
                    3 => rows.OrderBy(x => x.Opt == null).ThenBy(x => x.Opt),
                    4 => rows.Take(n),
                    5 => rows.Where(x => x.V < n),
                    _ => rows.OrderByDescending(x => x.V % 3).ThenByDescending(x => x.Name),
                };
            }
            return rows;
        }
    }

    private record Named(int Id, string Name);

    /// <summary>Whether there are rows is not asked in order; the sort also met a bug of the engine's optimizer.</summary>
    [Fact]
    public void Any_does_not_sort()
    {
        Named[] list = [new(1, "one"), new(2, "two"), new(3, "three"), new(4, "four")];
        using var df = DataFrame.From<Named>(list);
        foreach (int id in (int[])[1, 3, 9])
        {
            bool Any(IQueryable<Named> rows)
            {
                var q = rows.OrderByDescending(x => x.Name);
                return q.Except(q.Take(2)).OrderByDescending(x => x.Name).Any(x => x.Id == id);
            }
            bool All(IQueryable<Named> rows)
            {
                var q = rows.OrderByDescending(x => x.Name);
                return q.Except(q.Take(2)).OrderByDescending(x => x.Name).All(x => x.Id == id);
            }
            bool Contains(IQueryable<Named> rows)
            {
                var q = rows.OrderByDescending(x => x.Name);
                return q.Intersect(q.Take(2)).OrderByDescending(x => x.Name).Contains(list[0] with { Id = id });
            }
            Assert.Equal(Any(list.AsQueryable()), Any(df.AsQueryable<Named>()));
            Assert.Equal(All(list.AsQueryable()), All(df.AsQueryable<Named>()));
            Assert.Equal(Contains(list.AsQueryable()), Contains(df.AsQueryable<Named>()));
        }
        // The order chooses the rows beneath a slice.
        Assert.True(df.AsQueryable<Named>().OrderBy(x => x.Name).Take(1).Any(x => x.Name == "four"));
        Assert.False(df.AsQueryable<Named>().OrderBy(x => x.Name).Take(1).Any(x => x.Name == "one"));
    }
}
