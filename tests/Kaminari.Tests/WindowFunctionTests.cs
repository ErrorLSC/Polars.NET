using Kaminari.Linq;
using Kaminari.Linq.Windows;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>Window functions on values (<c>e.Amount.Sum().Over(w)</c>): against the same windows in SQL and against .NET over the rows; the windows a <c>let</c> names; what is refused, and how.</summary>
public sealed class WindowFunctionTests
{
    public enum Kind { Late = 7, Early = 2 }
    public sealed record Sale(int Id, string Shop, DateOnly Day, DateTime At, int Amount, long Units, decimal Price, double? Bonus, string? Note, Kind Kind);
    public sealed record Two<TA, TB>(int Id, TA A, TB B);
    public sealed record One<T>(int Id, T A);

    private static readonly Sale[] Sales = Made();

    private static Sale[] Made()
    {
        Random random = new(5);
        string[] shops = ["a", "b", "c"];
        return [.. Enumerable.Range(0, 60).Select(i => new Sale(i, shops[random.Next(3)], new DateOnly(2024, 1, 1).AddDays(random.Next(25)), new DateTime(2024, 1, 1).AddHours(random.Next(200)),
            random.Next(1, 50), random.Next(1000), random.Next(1, 900) / 100m, random.Next(4) == 0 ? null : random.Next(100) / 8.0, random.Next(5) == 0 ? null : $"n{random.Next(9)}", random.Next(2) == 0 ? Kind.Late : Kind.Early))];
    }

    private static Query<Sale> Rows => Sales.AsQuery();

    private static void Same<T>(string sql, IQueryable<One<T>> query)
    {
        SqlCatalog catalog = new();
        catalog.Add("s", Rows);
        string text = $"SELECT id, {sql} AS a FROM s ORDER BY id";
        List<One<T>> expected = catalog.Query(text).ToList<One<T>>();
        Assert.Equal(60, expected.Count);
        Assert.Equal(expected, query.OrderBy(static r => r.Id).ToList());
    }

    [Fact]
    public void ThePlaceOfARow()
    {
        Same("row_number() OVER (PARTITION BY shop ORDER BY day, id)", Rows.Select(static e => new One<long>(e.Id, Window.RowNumber().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day).ThenBy(e.Id)))));
        Same("rank() OVER (PARTITION BY shop ORDER BY day)", Rows.Select(static e => new One<long>(e.Id, Window.Rank().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day)))));
        Same("dense_rank() OVER (ORDER BY day DESC)", Rows.Select(static e => new One<long>(e.Id, Window.DenseRank().Over(Window.OrderByDescending(e.Day)))));
        Same("percent_rank() OVER (PARTITION BY shop ORDER BY day)", Rows.Select(static e => new One<double>(e.Id, Window.PercentRank().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day)))));
        Same("cume_dist() OVER (PARTITION BY shop ORDER BY day)", Rows.Select(static e => new One<double>(e.Id, Window.CumeDist().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day)))));
        foreach (int parts in (int[])[1, 4, 100])
            Same($"ntile({parts}) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(e => new One<long>(e.Id, Window.NTile(parts).Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
    }

    [Fact]
    public void Aggregates_OfThePartition_AndUpToTheRow()
    {
        Same("sum(amount) OVER (PARTITION BY shop)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(e.Shop))));
        Same("sum(amount) OVER (PARTITION BY shop ORDER BY day)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day)))));
        Same("sum(units) OVER (ORDER BY day DESC)", Rows.Select(static e => new One<long>(e.Id, e.Units.Sum().Over(Window.OrderByDescending(e.Day)))));
        Same("avg(amount) OVER (PARTITION BY shop, kind)", Rows.Select(static e => new One<double>(e.Id, e.Amount.Average().Over(new { e.Shop, e.Kind }))));
        Same("avg(bonus) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<double?>(e.Id, e.Bonus.Average().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("min(note) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<string?>(e.Id, e.Note.Min().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("max(day) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<DateOnly>(e.Id, e.Day.Max().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("median(amount) OVER (PARTITION BY shop)", Rows.Select(static e => new One<double?>(e.Id, e.Amount.Median().Over(e.Shop))));
        Same("stddev(amount) OVER (PARTITION BY shop)", Rows.Select(static e => new One<double?>(e.Id, e.Amount.StdDev().Over(e.Shop))));
        Same("variance(amount) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<double?>(e.Id, e.Amount.Variance().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("count(*) OVER (PARTITION BY shop ORDER BY day)", Rows.Select(static e => new One<long>(e.Id, Window.Count().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day)))));
        Same("count(note) OVER (PARTITION BY shop)", Rows.Select(static e => new One<long>(e.Id, Window.Count(e.Note).Over(e.Shop))));
    }

    [Fact]
    public void Frames()
    {
        Same("sum(amount) OVER (PARTITION BY shop ORDER BY id ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id).Rows(-6, 0)))));
        Same("avg(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)", Rows.Select(static e => new One<double>(e.Id, e.Amount.Average().Over(Window.OrderBy(e.Id).Rows(-2, 2)))));
        Same("max(amount) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Max().Over(Window.OrderBy(e.Id).Rows(0, null)))));
        Same("sum(amount) OVER (PARTITION BY shop ORDER BY day GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day).Groups(-1, 0)))));
        Same("sum(amount) OVER (PARTITION BY shop ORDER BY day RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(Window.PartitionBy(e.Shop).OrderBy(e.Day).Range(TimeSpan.FromDays(-6), TimeSpan.Zero)))));
        Same("sum(amount) OVER (ORDER BY \"At\" RANGE BETWEEN INTERVAL 5 HOUR PRECEDING AND INTERVAL 1 HOUR FOLLOWING)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(Window.OrderBy(e.At).Range(TimeSpan.FromHours(-5), TimeSpan.FromHours(1))))));
        Same("sum(amount) OVER (ORDER BY units RANGE BETWEEN 100 PRECEDING AND CURRENT ROW)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Sum().Over(Window.OrderBy(e.Units).Range(-100, 0)))));
        Assert.Equal(Sales.Select(static e => Sales.Where(o => o.Price >= e.Price - 2 && o.Price <= e.Price + 1).Sum(static o => o.Amount)), Rows.Select(static e => e.Amount.Sum().Over(Window.OrderBy(e.Price).Range(-2, 1))).ToList());
        // No rows in the frame: a sum of 0, as LINQ's, and no average.
        Assert.Equal([(5, 3.0), (2, 2.0), (0, null)], new[] { 1, 3, 2 }.Select(static (n, i) => new One<int>(i, n)).ToArray().AsQuery()
            .Select(static r => ValueTuple.Create(r.A.Sum().Over(Window.OrderBy(r.Id).Rows(1, 5)), ((double?)r.A).Average().Over(Window.OrderBy(r.Id).Rows(1, 1)))).ToList());
        Same("last_value(note) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<string?>(e.Id, e.Note.LastValue().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("last_value(id) OVER (PARTITION BY shop ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)", Rows.Select(static e => new One<int>(e.Id, e.Id.LastValue().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id).Rows(null, null)))));
        Same("first_value(price) OVER (PARTITION BY shop ORDER BY id DESC)", Rows.Select(static e => new One<decimal>(e.Id, e.Price.FirstValue().Over(Window.PartitionBy(e.Shop).OrderByDescending(e.Id)))));
    }

    [Fact]
    public void TheRowsBeforeAndBehind()
    {
        Same("lag(amount) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<int?>(e.Id, e.Amount.Lag().Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("lead(note, 2) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<string?>(e.Id, e.Note.Lead(2).Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("lag(note, 1, '-') OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<string?>(e.Id, e.Note.Lag(1, "-").Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("lag(amount, 3, 0) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<int>(e.Id, e.Amount.Lag(3, 0).Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Same("bonus - lag(bonus) OVER (PARTITION BY shop ORDER BY id)", Rows.Select(static e => new One<double?>(e.Id, (e.Bonus - e.Bonus.Lag()).Over(Window.PartitionBy(e.Shop).OrderBy(e.Id)))));
        Assert.Equal(Sales.Select(static (e, i) => i == 0 ? (int?)null : Sales[i - 1].Amount), Rows.Select(static e => e.Amount.Lag()).ToList());
    }

    [Fact]
    public void SeveralFunctions_AndValuesOfTheRow_UnderOneOver()
    {
        Same("amount - avg(amount) OVER (PARTITION BY shop)", Rows.Select(static e => new One<double>(e.Id, (e.Amount - e.Amount.Average()).Over(e.Shop))));
        Same("sum(amount) OVER (PARTITION BY shop ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) * row_number() OVER (PARTITION BY shop ORDER BY id)",
            Rows.Select(static e => new One<long>(e.Id, (e.Amount.Sum() * Window.RowNumber()).Over(Window.PartitionBy(e.Shop).OrderBy(e.Id).Rows(-1, 0)))));
        Same("sum(amount) OVER (PARTITION BY shop) - sum(amount) OVER (PARTITION BY kind)", Rows.Select(static e => new One<int>(e.Id, (e.Amount.Sum().Over(e.Shop) - e.Amount.Sum()).Over(e.Kind))));

        var totals = Sales.GroupBy(static e => e.Shop).ToDictionary(static g => g.Key, static g => g.Average(static e => e.Amount));
        Assert.Equal(Sales.Select(e => Math.Round(Sales.Where(o => o.Shop == e.Shop).Sum(o => o.Amount - totals[o.Shop]), 6)),
            Rows.Select(static e => Math.Round((e.Amount - e.Amount.Average()).Sum().Over(e.Shop), 6)).ToList());
        Assert.Equal(Sales.Select(static e => e.Amount * 100 / Sales.Sum(static o => o.Amount)), Rows.Select(static e => e.Amount * 100 / e.Amount.Sum()).ToList());
    }

    [Fact]
    public void AWindow_NamedByALet()
    {
        var query = from e in Rows
                    let half = e.Amount / 2
                    let w = Window.PartitionBy(e.Shop).OrderBy(e.Day).ThenBy(e.Id)
                    let number = Window.RowNumber().Over(w)
                    where number <= 3
                    orderby e.Shop, number
                    select new Two<long, int>(e.Id, number, half.Sum().Over(w.Rows(-1, 0)));
        var expected = Sales.GroupBy(static e => e.Shop).OrderBy(static g => g.Key).SelectMany(static g =>
        {
            Sale[] first = [.. g.OrderBy(static e => e.Day).ThenBy(static e => e.Id).Take(3)];
            return first.Select((e, i) => new Two<long, int>(e.Id, i + 1, e.Amount / 2 + (i > 0 ? first[i - 1].Amount / 2 : 0)));
        });
        Assert.Equal(expected, query.ToList());

        var beside = Rows.Select(static e => new { e.Id, e.Amount, W = Window.OrderBy(e.Id) }).Select(static t => new One<int>(t.Id, t.Amount.Sum().Over(t.W)));
        Same("sum(amount) OVER (ORDER BY id)", beside);

        var byKind = from e in Rows let w = Window.PartitionBy(e.Kind) select new { e.Id, Most = e.Amount.Max().Over(w) };
        var twice = from e in Rows
                    let w = Window.PartitionBy(e.Shop)
                    join o in byKind on e.Id equals o.Id
                    select new One<int>(e.Id, o.Most - e.Amount.Max().Over(w));
        ArgumentException refused = Assert.ThrowsAny<ArgumentException>(() => twice.ToList());
        Assert.Contains("both named w", refused.Message);
    }

    [Fact]
    public void NullsAndEnums_AreOrdered_AsAQueryOrdersThem()
    {
        var numbered = Rows.Select(static e => new Two<long, long>(e.Id, Window.RowNumber().Over(Window.OrderBy(e.Kind).ThenByDescending(e.Bonus).ThenBy(e.Id)), Window.RowNumber().Over(Window.OrderBy(e.Note).ThenBy(e.Id)))).ToList();
        Assert.Equal(Sales.OrderBy(static e => e.Kind).ThenByDescending(static e => e.Bonus).ThenBy(static e => e.Id).Select(static e => e.Id), numbered.OrderBy(static r => r.A).Select(static r => r.Id));
        Assert.Equal(Sales.OrderBy(static e => e.Note, StringComparer.Ordinal).ThenBy(static e => e.Id).Select(static e => e.Id), numbered.OrderBy(static r => r.B).Select(static r => r.Id));
    }

    [Fact]
    public void InAFilter_AnOrder_AndOverFiles()
    {
        Assert.Equal(Sales.GroupBy(static e => e.Shop).Select(static g => g.Max(static e => e.Amount)).Order(),
            Rows.Where(static e => Window.RowNumber().Over(Window.PartitionBy(e.Shop).OrderByDescending(e.Amount)) == 1).Select(static e => e.Amount).ToList().Order());
        Assert.Equal(Sales.OrderByDescending(static e => Sales.Count(o => o.Shop == e.Shop)).ThenBy(static e => e.Id).Select(static e => e.Id),
            Rows.OrderByDescending(static e => Window.Count().Over(e.Shop)).ThenBy(static e => e.Id).Select(static e => e.Id).ToList());
    }

    /// <summary>A subquery of each row's own: its windows are over the rows of that subquery alone, whatever holds them to the row outside.</summary>
    [Fact]
    public void InASubquery_OfEachRow()
    {
        // The values, in the order of the days, of the sales a row's subquery reads; numbered, added up.
        static Sale[] Read(Sale e, Func<Sale, Sale, bool> of) => [.. Sales.Where(o => of(o, e)).OrderBy(static o => o.Day).ThenBy(static o => o.Id)];
        static int Running(Sale[] read) => read.Select((_, i) => read.Take(i + 1).Sum(static o => o.Amount)).Sum();

        Assert.Equal(Sales.Select(static e => ((long?)Read(e, static (o, e) => o.Shop == e.Shop).Length, Running(Read(e, static (o, e) => o.Shop == e.Shop)))),
            Rows.Select(static e => ValueTuple.Create(
                Rows.Where(o => o.Shop == e.Shop).Select(static o => (long?)Window.RowNumber().Over(Window.OrderBy(o.Day).ThenBy(o.Id))).Max(),
                Rows.Where(o => o.Shop == e.Shop).Select(static o => o.Amount.Sum().Over(Window.OrderBy(o.Day).ThenBy(o.Id))).Sum())).ToList());
        // No equality: each row outside reads other rows.
        Assert.Equal(Sales.Select(static e => ((long?)Read(e, static (o, e) => o.Day < e.Day).Length is long n and > 0 ? n : (long?)null, Running(Read(e, static (o, e) => o.Day < e.Day)))),
            Rows.Select(static e => ValueTuple.Create(
                Rows.Where(o => o.Day < e.Day).Select(static o => (long?)Window.RowNumber().Over(Window.OrderBy(o.Day).ThenBy(o.Id))).Max(),
                Rows.Where(o => o.Day < e.Day).Select(static o => o.Amount.Sum().Over(Window.OrderBy(o.Day).ThenBy(o.Id))).Sum())).ToList());
        // Both, and a window with a partition of its own.
        Assert.Equal(Sales.Select(static e => Read(e, static (o, e) => o.Shop == e.Shop && o.Id <= e.Id).GroupBy(static o => o.Kind).Max(static g => g.Sum(static o => o.Amount))),
            Rows.Select(static e => Rows.Where(o => o.Shop == e.Shop && o.Id <= e.Id).Select(static o => o.Amount.Sum().Over(o.Kind)).Max()).ToList());
        // The value of the row outside within the window's function.
        Assert.Equal(Sales.Select(static e => Read(e, static (o, e) => o.Shop == e.Shop).Sum(o => o.Amount * e.Id)),
            Rows.Select(static e => Rows.Where(o => o.Shop == e.Shop).Select(o => (o.Amount * e.Id).Sum().Over(Window.OrderBy(o.Day))).Max()).ToList());
        // Rows taken before the window are all it reads, also where one value of it is asked for.
        Assert.Equal(Sales.Select(static e => Read(e, static (o, e) => o.Shop == e.Shop).Take(3).Sum(static o => o.Amount)),
            Rows.Select(static e => Rows.Where(o => o.Shop == e.Shop).OrderBy(static o => o.Day).ThenBy(static o => o.Id).Take(3).Select(static o => o.Amount.Sum().Over(o.Amount > 0)).First()).ToList());
        // In the subquery's own filter, and one that reads no row outside.
        Assert.Equal(Sales.Select(static e => Read(e, static (o, e) => o.Shop == e.Shop).Take(3).Sum(static o => o.Amount)),
            Rows.Select(static e => Rows.Where(o => o.Shop == e.Shop).Where(static o => Window.RowNumber().Over(Window.OrderBy(o.Day).ThenBy(o.Id)) <= 3).Sum(static o => o.Amount)).ToList());
        Assert.Equal(Enumerable.Repeat(60L, 60), Rows.Select(static e => Rows.Select(static o => Window.RowNumber().Over(Window.OrderBy(o.Id))).Max()).ToList());
        Assert.Equal(Sales.Select(static e => Read(e, static (o, e) => o.Shop == e.Shop)[^1].Id),
            Rows.Select(static e => Rows.Where(o => o.Shop == e.Shop).OrderBy(static o => o.Id).Select(static o => o.Id.LastValue().Over(Window.OrderBy(o.Day).ThenBy(o.Id).Rows(null, null))).First()).ToList());
    }

    [Fact]
    public void WhatIsRefused_SaysWhy()
    {
        Refused("no function of other rows", static q => q.Select(static e => e.Amount.Over(e.Shop)));
        Refused("Window.OrderBy", static q => q.Select(static e => (int)Window.Rank().Over(e.Shop)));
        Refused("Window.OrderBy", static q => q.Select(static e => e.Id + (int)Window.Rank()));
        Refused("Lead(1)", static q => q.Select(static e => e.Amount.Lag(-1, 0).Over(Window.OrderBy(e.Id))));
        Refused("same for", static q => q.Select(static e => e.Amount.Lag(e.Id, 0).Over(Window.OrderBy(e.Id))));
        Refused("ends before it starts", static q => q.Select(static e => e.Amount.Sum().Over(Window.OrderBy(e.Id).Rows(0, -6))));
        Refused("TimeSpan.FromDays(-6)", static q => q.Select(static e => e.Amount.Sum().Over(Window.OrderBy(e.Day).Range(-6, 0))));
        Refused("exactly one", static q => q.Select(static e => e.Amount.Sum().Over(Window.OrderBy(e.Id).ThenBy(e.Units).Range(-6, 0))));
        Refused("whole number of the units", static q => q.Select(static e => e.Amount.Sum().Over(Window.OrderBy(e.Day).Range(TimeSpan.FromHours(-6), TimeSpan.Zero))));
        Refused("e.Id.LastValue()", static q => q.Select(static e => e.LastValue().Over(e.Shop)).Select(static e => e.Id));
        Refused("name the members", static q => q.Select(static e => e.Amount.Sum().Over(e)));
        var held = from e in Rows let w = Window.PartitionBy(e.Shop) select new { e.Id, w };
        Assert.Contains("hold the window w", Assert.Throws<Samidare.InvalidQueryArgumentException>(() => held.ToList()).Message);
        Assert.Equal(60, held.Select(static t => t.Id).ToList().Count);
        Refused("too large", static q => q.Select(static e => e.Amount.Sum().Over(Window.OrderBy(e.Price).Range(-20, 0))));
        Refused("overflow", static q => q.Select(static e => (e.Amount + int.MaxValue - 100).Sum().Over(e.Shop)), typeof(OverflowException));
        Refused("above 0", static q => q.Select(static e => (int)Window.NTile(0).Over(Window.OrderBy(e.Id))));
        Assert.Contains("within one alone", Assert.Throws<InvalidOperationException>(static () => 5.Sum()).Message);

        static void Refused(string part, Func<IQueryable<Sale>, IQueryable<int>> query, Type? kind = null) => Assert.Contains(part, Assert.Throws(kind ?? typeof(Samidare.InvalidQueryArgumentException), () => query(Rows).ToList()).Message);
    }

    [Fact]
    public void TheMethodsOfLinq_AreNotTakenOver()
    {
        int[] numbers = [3, 1, 2];
        Assert.Equal((6, 1, 3, 3, 2.0), (numbers.Sum(), numbers.Min(), numbers.First(), numbers.Count(), numbers.Average()));
        Assert.Equal(('a', 2), ("ab".First(), "ab".Count()));
        Assert.Equal(Sales.GroupBy(static e => e.Shop).Select(static g => (g.Key, g.Sum(static e => e.Amount))).Order(), Rows.GroupBy(static e => e.Shop).Select(static g => ValueTuple.Create(g.Key, g.Sum(static e => e.Amount))).ToList().Order());
    }
}
