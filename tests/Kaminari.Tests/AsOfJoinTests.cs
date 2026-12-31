using Kaminari.Linq;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>AsOfJoin and AsOfLeftJoin: against a loop over the rows and, where SQL can say the same, against its ASOF JOIN; what they refuse, and where.</summary>
public sealed class AsOfJoinTests
{
    public sealed record Trade(int Id, string? Symbol, int Venue, DateTime? Time, long Quantity);
    public sealed record Quote(int Id, string? Symbol, int Venue, DateTime? Time, double? Price);
    public sealed record Found(int Id, int? Quote, double? Price);
    public record struct Rate(string Code, DateOnly Day, decimal Value, int Number);
    public sealed record Bill(int Id, string Code, DateOnly Day);

    private static readonly DateTime Start = new(2024, 3, 1);

    private static (Trade[] Trades, Quote[] Quotes) Made(int seed)
    {
        Random random = new(seed);
        string?[] symbols = ["A", "B", "C", null];
        DateTime? At() => random.Next(12) == 0 ? null : Start.AddMinutes(random.Next(60));
        return (
            [.. Enumerable.Range(0, random.Next(40)).Select(i => new Trade(i, symbols[random.Next(4)], random.Next(2), At(), random.Next(100)))],
            [.. Enumerable.Range(0, random.Next(40)).Select(i => new Quote(i, symbols[random.Next(4)], random.Next(2), At(), random.Next(4) == 0 ? null : random.Next(100) * 0.25))]);
    }

    // The match of a trade among the quotes that meet it: looking back the last of the latest, looking ahead the first of the earliest.
    private static Quote? Nearest(Trade t, Quote[] quotes, Func<Trade, Quote, bool> meets, bool back)
    {
        Quote? best = null;
        foreach (Quote q in quotes.Where(q => t.Time != null && q.Time != null && t.Symbol != null && q.Symbol != null && meets(t, q)))
            if (best is null || (back ? q.Time >= best.Time : q.Time < best.Time)) best = q;
        return best;
    }

    private static void Check(string sql, Func<Trade, Quote, bool> meets, bool back, Func<IQueryable<Trade>, IQueryable<Quote>, bool, IQueryable<Found>> join)
    {
        int matches = 0;
        for (int seed = 0; seed < 30; seed++)
        {
            var (trades, quotes) = Made(seed);
            foreach (bool left in (bool[])[false, true])
            {
                List<Found> expected = [.. trades.Select(t => (t, q: Nearest(t, quotes, meets, back))).Where(p => left || p.q != null).Select(p => new Found(p.t.Id, p.q?.Id, p.q?.Price))];
                matches += expected.Count(static f => f.Quote != null);
                Assert.Equal(expected, join(trades.AsQuery(), quotes.AsQuery(), left).ToList());
                if (sql == "") continue;
                SqlCatalog catalog = new();
                catalog.Add("t", trades.AsQuery());
                catalog.Add("q", quotes.AsQuery());
                string text = $"SELECT t.id, q.id AS quote, q.price FROM t ASOF {(left ? "LEFT" : "")} JOIN q ON {sql}";
                Assert.Equal(expected, catalog.Query(text).ToList<Found>());
            }
        }
        Assert.True(matches > 50, $"only {matches} matches");
    }

    [Fact]
    public void TheLastRowUpToATime() => Check(
        "t.symbol = q.symbol AND t.time >= q.time", static (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, true,
        static (ts, qs, left) => left
            ? ts.AsOfLeftJoin(qs, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, (t, q) => new Found(t.Id, q == null ? null : q.Id, q == null ? null : q.Price))
            : ts.AsOfJoin(qs, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, (t, q) => new Found(t.Id, q.Id, q.Price)));

    // The sides of a comparison may stand either way round.
    [Fact]
    public void TheFirstRowBehindATime_ByTwoKeys() => Check(
        "q.symbol = t.symbol AND q.venue = t.venue AND q.time > t.time", static (t, q) => t.Symbol == q.Symbol && t.Venue == q.Venue && q.Time > t.Time, false,
        static (ts, qs, left) => left
            ? ts.AsOfLeftJoin(qs, (t, q) => q.Symbol == t.Symbol && t.Venue == q.Venue && q.Time > t.Time, (t, q) => new Found(t.Id, q == null ? null : q.Id, q == null ? null : q.Price))
            : ts.AsOfJoin(qs, (t, q) => q.Symbol == t.Symbol && t.Venue == q.Venue && q.Time > t.Time, (t, q) => new Found(t.Id, q.Id, q.Price)));

    [Fact]
    public void TestsOfOneRowComeBeforeTheNearestIsLookedFor() => Check(
        "t.symbol = q.symbol AND t.time > q.time AND q.price > 5 AND t.quantity < 60", static (t, q) => t.Symbol == q.Symbol && t.Time > q.Time && q.Price > 5 && t.Quantity < 60, true,
        static (ts, qs, left) => left
            ? ts.AsOfLeftJoin(qs, (t, q) => t.Symbol == q.Symbol && t.Time > q.Time && q.Price > 5 && t.Quantity < 60, (t, q) => new Found(t.Id, q == null ? null : q.Id, q == null ? null : q.Price))
            : ts.AsOfJoin(qs, (t, q) => t.Symbol == q.Symbol && t.Time > q.Time && q.Price > 5 && t.Quantity < 60, (t, q) => new Found(t.Id, q.Id, q.Price)));

    // The tests are the engine's to ask, of rows in memory too: one it cannot is refused; and the sides it filters are the join's inputs.
    [Fact]
    public void TestsAreInThePlan()
    {
        var (trades, quotes) = Made(2);
        Query<int> inner = (Query<int>)trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Time >= q.Time && q.Price > 5 && t.Quantity < 60, (t, q) => t.Id);
        Assert.Contains("Filter: (col(\"Quantity\") < 60L)", inner.Plan);
        Assert.Contains("Filter: (col(\"Price\") > 5)", inner.Plan);
        Assert.Throws<QueryRefusedException>(() => trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Time >= q.Time && s_isOurs(q), (t, q) => t.Id).ToList());
        Assert.Throws<QueryRefusedException>(() => trades.AsQuery().AsOfLeftJoin(quotes, (t, q) => t.Time >= q.Time && s_isOurs(q), (t, q) => t.Id).ToList());
        // A delegate of a value is called: the same rows as of the test written out.
        Assert.Equal(trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Time >= q.Time && q.Venue > 1, (t, q) => new { t.Id, Of = q.Id }).ToList(),
            trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Time >= q.Time && s_isVenueOurs(q.Venue), (t, q) => new { t.Id, Of = q.Id }).ToList());
    }

    private static readonly Func<Quote, bool> s_isOurs = static quote => quote.Venue > 0;
    private static readonly Func<int, bool> s_isVenueOurs = static venue => venue > 1;

    // Of one query text with another length of time each: the length is part of what a plan is kept by.
    [Fact]
    public void NoFurtherApartThan()
    {
        foreach (int minutes in (int[])[0, 1, 4, 30])
        {
            TimeSpan most = TimeSpan.FromMinutes(minutes);
            for (int seed = 0; seed < 15; seed++)
            {
                var (trades, quotes) = Made(seed);
                Assert.Equal(
                    [.. trades.Select(t => (t.Id, Nearest(t, quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time && t.Time - q.Time <= most, true)?.Id))],
                    trades.AsQuery().AsOfLeftJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time && t.Time - q.Time <= most, (t, q) => ValueTuple.Create(t.Id, q == null ? (int?)null : q.Id)).ToList());
                Assert.Equal(
                    [.. trades.Select(t => (t.Id, Nearest(t, quotes, (t, q) => t.Symbol == q.Symbol && t.Time <= q.Time && q.Time - t.Time <= most, false)?.Id)).Where(static p => p.Item2 != null)],
                    trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time <= q.Time && most >= q.Time - t.Time, (t, q) => ValueTuple.Create(t.Id, (int?)q.Id)).ToList());
                // The other ways to say it.
                List<int> back = trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time && t.Time - q.Time <= most, (t, q) => t.Id).ToList();
                Assert.Equal(back, trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time && t.Time <= q.Time!.Value.AddMinutes(minutes), (t, q) => t.Id).ToList());
                Assert.Equal(back, trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time - most <= q.Time && t.Time >= q.Time, (t, q) => t.Id).ToList());
                Assert.Equal(back, trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time && q.Time + most >= t.Time, (t, q) => t.Id).ToList());
                Assert.Equal(back, trades.AsQuery().AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time && (t.Time - q.Time)!.Value.TotalMinutes <= minutes, (t, q) => t.Id).ToList());
            }
        }
    }

    // Structs, whose default stands for no match; dates, a number of days apart; whole numbers and decimals as keys.
    [Fact]
    public void StructsDatesAndNumbers()
    {
        DateOnly day = new(2024, 5, 10);
        Rate[] rates = [new("EUR", day.AddDays(-3), 1.1m, 7), new("USD", day.AddDays(-9), 1.2m, 9), new("EUR", day.AddDays(2), 1.3m, 12)];
        Bill[] bills = [new(1, "EUR", day), new(2, "USD", day), new(3, "GBP", day)];
        Assert.Equal([1.1m, 1.2m, 0m], bills.AsQuery().AsOfLeftJoin(rates, (b, r) => b.Code == r.Code && b.Day >= r.Day, (b, r) => r.Value).ToList());
        Assert.Equal([1.1m, 0m, 0m], bills.AsQuery().AsOfLeftJoin(rates, (b, r) => b.Code == r.Code && b.Day >= r.Day && b.Day.DayNumber - r.Day.DayNumber <= 5, (b, r) => r.Value).ToList());
        Assert.Equal([(bills[0], rates[0]), (bills[1], rates[1]), (bills[2], default)], bills.AsQuery().AsOfLeftJoin(rates, (b, r) => b.Code == r.Code && b.Day >= r.Day).ToList());
        Assert.Equal([(bills[0], rates[0]), (bills[1], rates[1])], bills.AsQuery().AsOfJoin(rates, (b, r) => b.Code == r.Code && b.Day >= r.Day).ToList());
        Assert.Equal([1], bills.AsQuery().AsOfJoin(rates, (b, r) => b.Code == r.Code && b.Day >= r.Day && b.Day <= r.Day.AddDays(5), (b, r) => b.Id).ToList());
        Assert.Equal([3], bills.AsQuery().AsOfJoin(rates, (b, r) => b.Id <= r.Number && b.Id + 4 >= r.Number, (b, r) => b.Id).ToList());
        // No equality; a narrower number beside a wider one; the most apart as a whole decimal.
        Assert.Equal([(1, 7), (2, 7), (3, 7)], bills.AsQuery().AsOfJoin(rates, (b, r) => (long)b.Id <= r.Number, (b, r) => ValueTuple.Create(b.Id, r.Number)).ToList());
        Assert.Equal([3], bills.AsQuery().AsOfJoin(rates, (b, r) => b.Id <= r.Number && r.Number - b.Id <= 4, (b, r) => b.Id).ToList());
        Assert.Equal([1, 2, 3], bills.AsQuery().AsOfJoin(rates, (b, r) => b.Id * 1.0m >= r.Value - 1m && b.Id * 1.0m - (r.Value - 1m) <= 3m, (b, r) => b.Id).ToList());
    }

    // The pairs of a left join: the row that is not there is null, also where its on key is no column of it.
    [Fact]
    public void PairsAndStepsBehind()
    {
        var (trades, quotes) = Made(3);
        Quote?[] nearest = [.. trades.Select(t => Nearest(t, quotes, static (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, true))];
        Assert.Contains(nearest, static q => q is null);
        Assert.Equal([.. trades.Zip(nearest)], trades.AsQuery().AsOfLeftJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time).ToList());
        Assert.Equal([.. nearest], trades.AsQuery().AsOfLeftJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time!.Value.AddTicks(0)).Select(static p => p.Inner).ToList());
        Assert.Equal(
            [.. trades.Zip(nearest).Where(static p => p.Second?.Price > 3).GroupBy(static p => p.First.Symbol).Select(static g => (g.Key, g.Sum(static p => p.Second!.Price * p.First.Quantity))).OrderBy(static g => g.Key)],
            trades.AsQuery().AsOfJoin(quotes.AsQuery().Where(static q => q.Id >= 0), (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, (t, q) => new { t.Symbol, t.Quantity, q.Price })
                .Where(static r => r.Price > 3).GroupBy(static r => r.Symbol).Select(static g => ValueTuple.Create(g.Key, g.Sum(static r => r.Price * r.Quantity))).OrderBy(static g => g.Item1).ToList());
        // Of a join's pairs, in turn.
        var twice = trades.AsQuery().AsOfLeftJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, (t, q) => new { t, q })
            .AsOfLeftJoin(quotes, (p, q) => p.t.Symbol == q.Symbol && p.t.Time < q.Time, (p, q) => new { p.t.Id, Before = p.q == null ? (int?)null : p.q.Id, Behind = q == null ? (int?)null : q.Id });
        Assert.Equal([.. trades.Zip(nearest, (t, q) => new { t.Id, Before = q?.Id, Behind = Nearest(t, quotes, static (t, q) => t.Symbol == q.Symbol && t.Time < q.Time, false)?.Id })], twice.ToList());
    }

    // A tuple that is not there is its default, whole or by its members, also held in the row of the next join.
    [Fact]
    public void TuplesHeldInRows()
    {
        Trade[] trades = [new(1, "A", 0, Start, 5), new(2, "B", 0, Start, 6), new(3, null, 0, Start.AddHours(2), 7)];
        (string Of, DateTime At, long V, string? Note)[] steps = [("A", Start.AddMinutes(-1), 30, "x"), ("A", Start.AddMinutes(1), 31, null), ("C", Start, 32, "y")];
        IQueryable<Trade> ts = trades.AsQuery();
        Assert.Equal(
            [new { Id = 1, Before = 30L, Behind = 31L }, new { Id = 2, Before = 0L, Behind = 0L }, new { Id = 3, Before = 0L, Behind = 0L }],
            ts.AsOfLeftJoin(steps, (t, s) => t.Symbol == s.Of && t.Time >= s.At, (t, s) => new { t, s })
                .AsOfLeftJoin(steps, (p, s) => p.t.Symbol == s.Of && p.t.Time < s.At, (p, s) => new { p.t.Id, Before = p.s.V, Behind = s.V }).ToList());
        Assert.Equal([(trades[0], steps[0]), (trades[1], default), (trades[2], default)], ts.AsOfLeftJoin(steps, (t, s) => t.Symbol == s.Of && t.Time >= s.At).ToList());
        // The joins by equal keys alike, as LINQ to Objects has them.
        static List<(int, long, long)> Twice(IQueryable<Trade> ts, (string Of, DateTime At, long V, string? Note)[] steps) =>
            [.. ts.LeftJoin(steps, t => t.Symbol, s => s.Of, (t, s) => new { t, s }).LeftJoin(steps, p => p.t.Symbol, s => s.Of, (p, s) => ValueTuple.Create(p.t.Id, p.s.V, s.V))];
        Assert.Equal(Twice(trades.AsQueryable(), steps), Twice(ts, steps));
        static List<(Trade?, (string, DateTime, long, string?))> Full(IQueryable<Trade> ts, (string Of, DateTime At, long V, string? Note)[] steps) =>
            [.. ts.FullJoin(steps, t => t.Symbol, s => s.Of, (t, s) => ValueTuple.Create(t, s), null)];
        Assert.Equal(Full(trades.AsQueryable(), steps), Full(ts, steps));
    }

    [Fact]
    public void WhatIsNoSuchCondition_IsRefusedWhereItIsWritten()
    {
        var (trades, quotes) = Made(1);
        IQueryable<Trade> ts = trades.AsQuery();
        TimeSpan? none = null;
        Assert.Contains("needs an inequality", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Symbol == q.Symbol)));
        Assert.Contains("takes one inequality between the two rows, the nearest row being chosen by it, and here is another: (t.Id < q.Id)", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Time >= q.Time && t.Id < q.Id)));
        Assert.Contains("does not take ((t.Symbol == q.Symbol) OrElse (t.Venue == q.Venue))", Refusal(() => ts.AsOfJoin(quotes, (t, q) => (t.Symbol == q.Symbol || t.Venue == q.Venue) && t.Time >= q.Time)));
        Assert.Contains("does not take (t.Venue != q.Venue)", Refusal(() => ts.AsOfLeftJoin(quotes, (t, q) => t.Venue != q.Venue && t.Time >= q.Time)));
        Assert.Contains("one by one", Refusal(() => ts.AsOfJoin(quotes, (t, q) => new { t.Symbol } == new { q.Symbol } && t.Time >= q.Time)));
        Assert.Contains("the later less the earlier", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Time >= q.Time && q.Time - t.Time <= TimeSpan.FromMinutes(1))));
        Assert.Contains("said with <=", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Time >= q.Time && t.Time - q.Time < TimeSpan.FromMinutes(1))));
        Assert.Contains("said with <=", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Id >= q.Id && t.Id - 5 < q.Id)));
        Assert.Contains("here is another", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Time >= q.Time && t.Time <= q.Time!.Value.AddMonths(1))));
        Assert.Contains("not the -5", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Id >= q.Id && t.Id <= q.Id - 5)));
        Assert.Contains("is null", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Time >= q.Time && t.Time - q.Time <= none)));
        Assert.Contains("not the -00:01:00", Refusal(() => ts.AsOfJoin(quotes, (t, q) => t.Time >= q.Time && t.Time - q.Time <= TimeSpan.FromMinutes(-1))));
        Assert.Contains("AsQuery()", Refusal(() => trades.AsQueryable().AsOfJoin(quotes, (t, q) => t.Time >= q.Time)));

        static string Refusal(Func<object> join) => Assert.ThrowsAny<ArgumentException>(join).Message;
    }
}
