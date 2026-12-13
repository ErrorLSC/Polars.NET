using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// A sequence whose rows hold whole entities (<c>new { o, Week = 9 }</c>) as the second operand of a join, a set operation or
/// a subquery: <c>x.o.Week</c> is the entity's, whatever else in the row is named <c>Week</c>.
/// </summary>
public class LinqInnerRowTests
{
    private record Order(string Item, int Store, int Week, double Amount);
    private record Cap(string Item, int Store, double Most);
    private record Answer(object A, object B = null, object C = null, object D = null);

    private static readonly Order[] Orders =
        [new("b", 1, 2, 5), new("a", 1, 1, 1), new("a", 2, 3, 7), new("c", 3, 1, 9)];

    private static readonly Cap[] Caps = [new("a", 1, 3), new("b", 2, 4), new("d", 9, 0)];

    public static TheoryData<string> Shapes => [.. Queries.Keys];

    private static readonly Dictionary<string, Func<IQueryable<Order>, IQueryable<Cap>, IQueryable<Answer>>> Queries = new()
    {
        ["an entity beside a value"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, Twice = o.Amount * 2 }) on o.Week equals x.o.Week orderby o.Amount, x.o.Amount select new Answer(o.Amount, x.Twice, x.o.Store),
        ["a value named as a member of the entity"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, Week = 9 }) on o.Week equals x.o.Week orderby o.Amount, x.o.Amount select new Answer(o.Amount, x.Week, x.o.Week),
        ["a built object"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, key = new { W = o.Week + 1, Item = o.Store } }) on o.Week equals x.key.W orderby o.Amount, x.o.Amount select new Answer(o.Amount, x.key.W, x.key.Item, x.o.Item),
        ["a built object and a value of one name"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, Week = 9, key = new { o.Week } }) on o.Week equals x.key.Week orderby o.Amount, x.o.Amount select new Answer(o.Amount, x.Week, x.key.Week),
        ["a composite key of it"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, Week = 9 }) on new { o.Item, o.Week } equals new { x.o.Item, x.o.Week } orderby o.Amount select new Answer(o.Amount, x.Week, x.o.Week),
        ["joined rows"] = (q, caps) =>
            from o in q join x in q.Join(caps, o => o.Item, c => c.Item, (o, c) => new { o, c }) on o.Store equals x.c.Store orderby o.Amount, x.o.Amount select new Answer(o.Amount, x.o.Store, x.c.Store, x.c.Most),
        ["joined rows, left"] = (q, caps) =>
            from o in q
            join x in q.Join(caps, o => o.Item, c => c.Item, (o, c) => new { o, c }) on o.Store equals x.c.Store into found
            from x in found.DefaultIfEmpty()
            orderby o.Amount, x == null ? 0 : x.o.Amount
            select new Answer(o.Amount, x == null, x == null ? -1 : x.o.Store, x == null ? -1 : x.c.Most),
        ["used further"] = (q, _) =>
            from o in q
            join x in q.Select(o => new { o, Week = 9 }) on o.Week equals x.o.Week
            let sum = x.o.Week + x.Week
            where x.o.Amount > 1
            orderby o.Amount, x.o.Amount
            select new Answer(o.Amount, sum, x.o.Item),
        ["grouped by it"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, Week = 9 }) on o.Store equals x.o.Store group x.Week by x.o.Week into g orderby g.Key select new Answer(g.Key, g.Sum()),
        ["a cross join"] = (q, _) =>
            from o in q from x in q.Select(o => new { o, Week = 9 }) where o.Week == x.o.Week orderby o.Amount, x.o.Amount select new Answer(o.Amount, x.Week, x.o.Week),
        ["a cross join whose lambda names its row alike"] = (q, caps) =>
            from o in q from c in caps.Select(o => new { o.Item, o.Most }) orderby o.Amount, c.Most select new Answer(o.Amount, o.Item, c.Item, c.Most),
        ["an entity in a row in a row"] = (q, _) =>
            from o in q join x in q.Select(o => new { o, Week = 9 }).Select(t => new { t, Store = -1 }) on o.Week equals x.t.o.Week orderby o.Amount, x.t.o.Amount select new Answer(x.t.Week, x.t.o.Week, x.Store, x.t.o.Store),
        ["any"] = (q, _) =>
            q.Where(o => q.Select(x => new { x, Week = x.Week + 1 }).Any(y => y.Week == o.Week && y.x.Week == 1)).OrderBy(o => o.Amount).Select(o => new Answer(o.Amount, null, null, null)),
        ["any of built objects"] = (q, _) =>
            q.Where(o => q.Select(x => new { x, key = new { W = x.Week + 1 } }).Any(y => y.key.W == o.Week)).OrderBy(o => o.Amount).Select(o => new Answer(o.Amount, null, null, null)),
        ["an aggregate"] = (q, _) =>
            q.OrderBy(o => o.Amount).Select(o => new Answer(o.Amount, q.Select(x => new { x, Week = 100 }).Where(y => y.x.Week == o.Week).Sum(y => y.x.Amount + y.Week), null, null)),
        ["concatenated"] = (q, _) =>
            q.Select(o => new { o, Week = 9 }).Concat(q.Select(o => new { o, Week = 8 })).OrderBy(x => x.Week).ThenBy(x => x.o.Amount).Select(x => new Answer(x.Week, x.o.Week, x.o.Item, null)),
        ["concatenated, with a computed value"] = (q, _) =>
            q.Select(o => new { o, T = o.Week + 1 }).Concat(q.Select(o => new { o, T = o.Week + 2 })).OrderBy(x => x.T).ThenBy(x => x.o.Amount).Select(x => new Answer(x.T, x.o.Week, x.o.Item, null)),
        ["concatenated joined rows"] = (q, caps) =>
            q.Join(caps, o => o.Item, c => c.Item, (o, c) => new { o, c }).Concat(q.Join(caps, o => o.Store, c => c.Store, (o, c) => new { o, c })).OrderBy(x => x.o.Amount).ThenBy(x => x.c.Most).Select(x => new Answer(x.o.Store, x.c.Store, x.o.Item, x.c.Item)),
        ["concatenated built objects"] = (q, _) =>
            q.Select(o => new { o, key = new { Item = o.Store } }).Concat(q.Select(o => new { o, key = new { Item = o.Week } })).OrderBy(x => x.key.Item).ThenBy(x => x.o.Amount).Select(x => new Answer(x.key.Item, x.o.Item, null, null)),
        ["united"] = (q, _) =>
            q.Select(o => new { o, T = o.Week + 1 }).Union(q.Select(o => new { o, T = 2 })).OrderBy(x => x.T).ThenBy(x => x.o.Amount).Select(x => new Answer(x.T, x.o.Week, null, null)),
        ["except"] = (q, _) =>
            q.Select(o => new { o, key = new { Item = o.Store } }).Except(q.Where(o => o.Week == 1).Select(o => new { o, key = new { Item = o.Week } })).OrderBy(x => x.o.Amount).Select(x => new Answer(x.key.Item, x.o.Item, null, null)),
    };

    [Theory]
    [MemberData(nameof(Shapes))]
    public void Its_members_are_those_of_the_entity(string shape)
    {
        var query = Queries[shape];
        Answer[] expected = [.. query(Orders.AsQueryable(), Caps.AsQueryable())];

        using var orders = DataFrame.From<Order>(Orders);
        using var caps = DataFrame.From<Cap>(Caps);

        Assert.NotEmpty(expected);
        Assert.Equal(expected, query(orders.AsQueryable<Order>(), caps.AsQueryable<Cap>()).ToArray());
    }

    /// <summary>The element of a join's other side in the result: whole, or null where an outer join found none.</summary>
    [Fact]
    public void It_comes_back_whole()
    {
        using var orders = DataFrame.From<Order>(Orders);
        using var caps = DataFrame.From<Cap>(Caps);

        Same((q, c) => from o in q join x in c.Select(c => new { c.Item, c.Most }) on o.Item equals x.Item orderby o.Amount select new { o.Amount, x });
        Same((q, c) => from o in q join x in c.Select(c => new { c.Item, c.Most }) on o.Item equals x.Item into found from x in found.DefaultIfEmpty() orderby o.Amount select new { o.Amount, x });
        Same((q, c) => from o in q join x in c.Select(c => new { c.Item, c.Most }) on o.Item equals x.Item into found from x in found.DefaultIfEmpty() orderby o.Amount select new { o, x, IsMissing = x == null });
        Same((q, c) => from o in q join x in c.Select(c => new { c, Most = 1 }) on o.Item equals x.c.Item into found from x in found.DefaultIfEmpty() orderby o.Amount select new { o.Amount, x });
        Same((q, c) => from o in q join x in c.Select(c => new { c, Most = 1 }) on o.Item equals x.c.Item orderby o.Amount select new { o.Amount, x.c, x.Most });

        void Same<T>(Func<IQueryable<Order>, IQueryable<Cap>, IQueryable<T>> query) =>
            Assert.Equal(query(Orders.AsQueryable(), Caps.AsQueryable()).ToArray(), query(orders.AsQueryable<Order>(), caps.AsQueryable<Cap>()).ToArray());
    }
}
