using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests;

/// <summary>A <c>let</c> that names several values at once (<c>let key = new { x.A, x.B }</c>), and what may be done with it.</summary>
public class LinqLetCompositeTests
{
    private record Order(string Item, int Store, int Week, double Amount);
    private record Cap(string Item, int Store, double Most);
    private record Answer(string Item, int Store, double Value, double? Other = null);

    private static readonly Order[] Orders =
        [new("b", 1, 2, 5), new("a", 1, 1, 1), new("a", 2, 1, 7), new("a", 1, 3, 4), new("b", 1, 1, 3), new("a", 1, 2, 2), new("c", 1, 1, 9)];

    private static readonly Cap[] Caps = [new("a", 1, 3), new("b", 1, 4), new("c", 9, 0)];

    public static TheoryData<string> Shapes => [.. Queries.Keys];

    private static readonly Dictionary<string, Func<IQueryable<Order>, IQueryable<Cap>, IQueryable<Answer>>> Queries = new()
    {
        ["its members"] = (orders, _) =>
            from o in orders let key = new { o.Item, o.Store } where key.Store == 1 orderby key.Item, o.Week select new Answer(key.Item, key.Store, o.Amount),
        ["computed members"] = (orders, _) =>
            from o in orders let k = new { Item = o.Item.ToUpper(), Twice = o.Store * 2 } orderby k.Twice, k.Item, o.Amount select new Answer(k.Item, k.Twice, o.Amount),
        ["a member named as another column"] = (orders, _) =>
            from o in orders let k = new { Item = o.Item, Store = o.Week, Week = o.Store } orderby k.Item, k.Store, k.Week select new Answer(k.Item, k.Store, k.Week, o.Week),
        ["group key"] = (orders, _) =>
            from o in orders let key = new { o.Item, o.Store } group o by key into g orderby g.Key.Item, g.Key.Store select new Answer(g.Key.Item, g.Key.Store, g.Sum(o => o.Amount)),
        ["computed group key"] = (orders, _) =>
            from o in orders let key = new { Item = o.Item.ToUpper(), Store = o.Store % 2 } group o.Amount by key into g orderby g.Key.Item, g.Key.Store select new Answer(g.Key.Item, g.Key.Store, g.Sum()),
        ["a computed member as the group key"] = (orders, _) =>
            from o in orders let k = new { Item = o.Item.ToUpper(), Store = o.Week } group new { k.Store, o.Amount } by k.Item into g orderby g.Key select new Answer(g.Key, g.Max(x => x.Store), g.Sum(x => x.Amount)),
        ["read inside a group"] = (orders, _) =>
            from o in orders let k = new { Item = o.Week, Amount = o.Amount * 2 } group k by o.Item into g orderby g.Key select new Answer(g.Key, g.Max(k => k.Item), g.Sum(k => k.Amount)),
        ["read inside a group, beside another value"] = (orders, _) =>
            from o in orders let k = new { Item = o.Week, Amount = o.Amount * 2 } group new { k, o.Store } by o.Item into g orderby g.Key select new Answer(g.Key, g.Max(x => x.k.Item), g.Sum(x => x.k.Amount), g.Sum(x => x.Store)),
        ["read inside a group of whole rows"] = (orders, _) =>
            orders.Select(o => new { o, k = new { Item = o.Week, Amount = o.Amount * 2 } }).GroupBy(x => x.o.Item).OrderBy(g => g.Key)
                .Select(g => new Answer(g.Key, g.Max(x => x.k.Item), g.Sum(x => x.k.Amount), g.Sum(x => x.o.Amount))),
        ["renamed, after a join"] = (orders, caps) =>
            orders.Select(o => new { o, k = new { Item = o.Item, Store = o.Week, Amount = o.Amount * 2 } })
                .Join(caps, x => x.k.Item, c => c.Item, (x, c) => new { x, c })
                .Select(y => new { again = y.x.k, y.c, y.x.o }).OrderBy(y => y.again.Amount).Select(y => new Answer(y.again.Item, y.again.Store, y.again.Amount, y.c.Most)),
        ["group by a method"] = (orders, _) =>
            orders.Select(o => new { o, k = new { o.Item, Store = o.Week } }).GroupBy(x => x.k, x => x.o.Amount).OrderBy(g => g.Key.Item).ThenBy(g => g.Key.Store).Select(g => new Answer(g.Key.Item, g.Key.Store, g.Sum(), null)),
        ["join key"] = (orders, caps) =>
            from o in orders let key = new { o.Item, o.Store } join c in caps on key equals new { c.Item, c.Store } orderby key.Item, o.Week select new Answer(key.Item, c.Store, o.Amount, c.Most),
        ["left join key"] = (orders, caps) =>
            from o in orders
            let key = new { o.Item, o.Store }
            join c in caps on key equals new { c.Item, c.Store } into found
            from c in found.DefaultIfEmpty()
            orderby key.Item, key.Store, o.Week
            select new Answer(key.Item, key.Store, o.Amount, c == null ? null : c.Most),
        ["after a join"] = (orders, caps) =>
            from o in orders
            join c in caps on o.Item equals c.Item
            let key = new { c.Item, o.Store, Room = c.Most - o.Amount }
            where key.Room > 0
            orderby key.Item, key.Store, key.Room
            select new Answer(key.Item, key.Store, key.Room, o.Amount),
        ["after a join, then grouped"] = (orders, caps) =>
            from o in orders
            join c in caps on o.Item equals c.Item
            let key = new { c.Item, o.Store }
            group o.Amount - c.Most by key into g
            orderby g.Key.Item, g.Key.Store
            select new Answer(g.Key.Item, g.Key.Store, g.Sum()),
        ["two of them"] = (orders, _) =>
            from o in orders let a = new { o.Item, Number = o.Store } let b = new { a.Item, Number = a.Number + o.Week } orderby b.Item, b.Number, a.Number select new Answer(b.Item, a.Number, b.Number),
        ["beside a value"] = (orders, _) =>
            from o in orders let twice = o.Amount * 2 let key = new { o.Item, Value = twice } let more = key.Value + 1 orderby more select new Answer(key.Item, o.Store, more, twice),
        ["holding a subquery"] = (orders, caps) =>
            from o in orders let key = new { o.Item, Known = caps.Any(c => c.Item == o.Item) } where key.Known orderby key.Item, o.Amount select new Answer(key.Item, o.Store, o.Amount),
    };

    [Theory]
    [MemberData(nameof(Shapes))]
    public void It_runs_in_the_engine(string shape)
    {
        var query = Queries[shape];
        Answer[] expected = [.. query(Orders.AsQueryable(), Caps.AsQueryable())];

        using var orders = DataFrame.From<Order>(Orders);
        using var caps = DataFrame.From<Cap>(Caps);
        var overFrames = query(orders.AsQueryable<Order>(), caps.AsQueryable<Cap>());

        Assert.NotEmpty(expected);
        Assert.Equal(expected, overFrames.ToArray());
        Assert.True(overFrames.Explain().Contains("100% Native Pushdown]"), overFrames.Explain());
    }

    /// <summary>The marker methods of windows have no meaning in memory: the key written out is what it is compared with.</summary>
    [Fact]
    public void It_partitions_and_orders_a_window()
    {
        using var df = DataFrame.From<Order>(Orders);
        var orders = df.AsQueryable<Order>();

        var named =
            from o in orders
            let key = new { o.Item, o.Store }
            let when = new { o.Week, o.Amount }
            orderby o.Item, o.Store, o.Week
            select new { o.Item, o.Store, Sum = o.Amount.Sum().Over(key), Before = ((double?)o.Amount).Shift(1).Over(key, o.Week), After = ((double?)o.Amount).Shift(-1).Over(key, when) };
        var written =
            from o in orders
            orderby o.Item, o.Store, o.Week
            select new
            {
                o.Item,
                o.Store,
                Sum = o.Amount.Sum().Over(new { o.Item, o.Store }),
                Before = ((double?)o.Amount).Shift(1).Over(new { o.Item, o.Store }, o.Week),
                After = ((double?)o.Amount).Shift(-1).Over(new { o.Item, o.Store }, new { o.Week, o.Amount }),
            };

        Assert.Contains("100% Native Pushdown]", named.Explain());
        Assert.Equal(written.ToArray(), named.ToArray());
        Assert.Equal([null, 1.0, 2.0], named.Where(r => r.Item == "a" && r.Store == 1).Select(r => r.Before).ToArray());
    }

    /// <summary>Whole, in the result, beside its row, and where the rest of the query runs in .NET.</summary>
    [Fact]
    public void It_comes_back_whole()
    {
        using var df = DataFrame.From<Order>(Orders);
        using var capped = DataFrame.From<Cap>(Caps);

        Same(orders => from o in orders let key = new { o.Item, Next = o.Week + 1 } orderby o.Amount select new { key, o.Amount });
        Same(orders => from o in orders let key = new { o.Item, Next = o.Week + 1 } orderby o.Amount select key);
        Same(orders => from o in orders let key = new { o.Item, o.Week } orderby o.Amount select new { o, key });
        Same(orders => orders.OrderBy(o => o.Amount).Select(o => new { o, key = new { o.Item, Next = o.Week + 1 } }));
        Same(orders => orders.OrderBy(o => o.Amount).Select(o => new { o, key = new { o.Item, Next = o.Week + 1 } }).Where(r => r.key.Next > 2));
        Same(orders => from o in orders let key = new { o.Item, Next = o.Week + 1 } where Odd(key.Next) orderby o.Amount select new { key.Item, o.Amount });
        Same(orders => (from o in orders let key = new { o.Item, o.Store } select key).Distinct().OrderBy(k => k.Item).ThenBy(k => k.Store));
        Same(orders => from o in orders let key = new { Item = (string)null } orderby o.Amount where key != null select new { o.Amount, key });
        Same(orders => from o in orders orderby o.Amount join c in capped.AsQueryable<Cap>() on o.Item equals c.Item into found from c in found.DefaultIfEmpty() let key = new { Item = c == null ? null : c.Item } select new { o.Amount, key });
        Same(orders => from o in orders let key = new { o.Item, o.Store } join c in capped.AsQueryable<Cap>() on o.Item equals c.Item orderby o.Amount select new { key, c });

        // The element of an outer join's missing side is null, though an object of nulls is not.
        Same(orders => from o in orders
                       join c in capped.AsQueryable<Cap>().Select(c => new { c.Item, c.Most }) on o.Item equals c.Item into found
                       from c in found.DefaultIfEmpty()
                       orderby o.Amount
                       select new { o.Amount, IsMissing = c == null, c });

        void Same<T>(Func<IQueryable<Order>, IQueryable<T>> query)
        {
            T[] expected = [.. query(Orders.AsQueryable())], found = [.. query(df.AsQueryable<Order>())];
            Assert.Equal(expected, found);
        }
    }

    /// <summary>Such an object is a constant when the query is compiled; a plan seen before comes from the cache.</summary>
    [Fact]
    public void It_may_hold_captured_values_alone()
    {
        using var df = DataFrame.From<Order>(Orders);
        foreach (double rate in (double[])[2, 2, 2, 3, 0.5, 2])
        {
            Answer[] expected = [.. Query(Orders.AsQueryable())];
            var query = Query(df.AsQueryable<Order>());

            Assert.Contains("100% Native Pushdown]", query.Explain());
            Assert.Equal(expected, query.ToArray());

            IQueryable<Answer> Query(IQueryable<Order> orders) =>
                from o in orders let p = new { Amount = rate, Week = 1 } where o.Week > p.Week orderby o.Amount select new Answer(o.Item, p.Week, o.Amount * p.Amount);
        }
    }

    /// <summary>Operators that look columns up by name do not read such a row: they refuse, rather than take a column of that name.</summary>
    [Fact]
    public void Operators_that_do_not_read_it_refuse()
    {
        using var df = DataFrame.From<Order>(Orders);
        var orders = df.AsQueryable<Order>();
        var rows = orders.Select(o => new { o, key = new { Item = o.Store, Week = o.Week } });

        Assert.Throws<PolarsPushdownException>(() => rows.DistinctBy(x => x.key.Item).ToArray());
    }

    /// <summary>An object in the object a let builds is a struct: its members are its own, not the columns of their names.</summary>
    [Fact]
    public void An_object_inside_it_is_read_by_its_own_members()
    {
        using var df = DataFrame.From<Order>(Orders);
        static string[] Ordered(IQueryable<Order> orders) =>
            [.. (from o in orders let key = new { o.Item, Inner = new { Week = -o.Week } } orderby key.Inner.Week, o.Amount, key.Item select new { o.Item, o.Amount, key.Inner.Week }).AsEnumerable().Select(r => $"{r}")];
        static string[] Kept(IQueryable<Order> orders) =>
            [.. (from o in orders let key = new { o.Item, Inner = new { Week = -o.Week } } where key.Inner.Week < -1 select new { key.Item, o.Week }).AsEnumerable().Select(r => $"{r}")];
        Assert.Equal(Ordered(Orders.AsQueryable()), Ordered(df.AsQueryable<Order>()));
        Assert.Equal(Kept(Orders.AsQueryable()), Kept(df.AsQueryable<Order>()));
        Assert.NotEmpty(Kept(df.AsQueryable<Order>()));
    }

    private static bool Odd(int number) => number % 2 == 1;
}
