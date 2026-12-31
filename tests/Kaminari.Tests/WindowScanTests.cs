using System.Globalization;
using Kaminari.Linq;
using Kaminari.Linq.Windows;
using Kaminari.Samidare.Sql;
using static Kaminari.Tests.UserMethods;

namespace Kaminari.Tests;

/// <summary>Values made from row to row with a state: <c>Window.Scan</c>, and functions with a state in SQL (<see cref="Scans"/>); what they do with nulls and failures, and what is refused.</summary>
public sealed class WindowScanTests
{
    public static TheoryData<string> Names => new([.. Scans.Queries.Select(static q => q.Name)]);

    [Theory]
    [MemberData(nameof(Names))]
    public void InLinq_AsALoopGives(string name)
    {
        var (_, query, _, expected) = Scans.Queries.Single(q => q.Name == name);
        Assert.Equal(ShapeText.Of(expected(), true), ShapeText.Of(query(Items.AsQuery()), true));
    }

    [Theory]
    [MemberData(nameof(Names))]
    public void InSql_AsALoopGives(string name)
    {
        var (_, _, sql, expected) = Scans.Queries.Single(q => q.Name == name);
        if (sql is null) return;
        Assert.Equal(ShapeText.Of(Scans.InSql(expected()), true), ShapeText.Of(Scans.Run(sql), true));
    }

    /// <summary>A lambda reads the row itself, and what is captured.</summary>
    [Fact]
    public void ALambda_IsTheNextState()
    {
        double share = 0.2;
        var smoothed = Items.AsQuery().OrderBy(static x => x.Id).Select(x => Window.Scan(x.Price, level => level + share * (x.Price - level) + (level > x.Price ? 1 : 0)).Over(Window.PartitionBy(x.Id % 7).OrderBy(x.Id))).ToList();
        double[] levels = [.. Items.Take(7).Select(static x => x.Price)];
        Assert.Equal(Items.Select(x => levels[x.Id % 7] += share * (x.Price - levels[x.Id % 7]) + (levels[x.Id % 7] > x.Price ? 1 : 0)), smoothed);

        // What .NET computes in a branch is not computed for other rows: a division by 0, a null's value, a function of a window beside it.
        var branches = Items.AsQuery().OrderBy(static x => x.Id)
            .Select(static x => Window.Scan(0, sum => (x.Id % 5 == 0 ? sum : sum + 100 / (x.Id % 5)) + (x.Stock.HasValue ? x.Stock.Value % 7 : 0) + (int)(x.Id - x.Id.Lag(1, 0).Over(Window.OrderBy(x.Id)))).Over(Window.OrderBy(x.Id))).ToList();
        int all = 0;
        Assert.Equal(Items.Select(x => all += (x.Id % 5 == 0 ? 0 : 100 / (x.Id % 5)) + (x.Stock ?? 0) % 7 + (x.Id == 0 ? 0 : 1)), branches);

        // A method and a text within it, an enum and a null read by it.
        var texts = Items.AsQuery().Where(static x => x.Id < 40).OrderBy(static x => x.Id)
            .Select(static x => Window.Scan("", text => text.Length > 12 ? Open.Band(x.Price) : text + (x.Grade == Grade.Low ? "l" : "h") + x.Stock).Over(x.Id % 3)).ToList();
        string[] before = ["", "", ""];
        Assert.Equal(Items.Take(40).Select(x => before[x.Id % 3] = before[x.Id % 3].Length > 12 ? Open.Band(x.Price) : before[x.Id % 3] + (x.Grade == Grade.Low ? "l" : "h") + x.Stock), texts);
    }

    /// <summary>One query run again with other values captured, in the lambda, as the first state and among the values: none is that of the run before.</summary>
    [Fact]
    public void WhatIsCaptured_IsThatOfEachRun()
    {
        foreach (int by in (int[])[2, 3, 5])
        {
            double start = by * 10;
            var rows = Items.AsQuery().Where(static x => x.Id < 3).OrderBy(static x => x.Id)
                .Select(x => new { A = Window.Scan(start, sum => sum + by).Over(Window.OrderBy(x.Id)), B = Window.Scan(start, Scans.Ordered, x.Price, by).Over(Window.OrderBy(x.Id)), C = Window.Scan(0L, Hidden, by).Over(Window.OrderBy(x.Id)) }).ToList();
            Assert.Equal([start + by, start + 2 * by, start + 3 * by], rows.Select(static r => r.A));
            Assert.Equal([by, 2L * by, 3L * by], rows.Select(static r => r.C));
        }
    }

    /// <summary>In a named window, beside other functions of it; a delegate, one of an object and a method no other code may call.</summary>
    [Fact]
    public void ANamedWindow_AndOtherDelegates()
    {
        int by = 2;
        ScanStep<long, int, long> step = (ref long sum, int id) => sum += id * by;
        var rows = (from x in Items.AsQuery()
                    let w = Window.PartitionBy(x.Id % 3).OrderBy(x.Id)
                    orderby x.Id
                    select new { Number = Window.RowNumber().Over(w), Sum = Window.Scan(0L, step, x.Id).Over(w), Own = Window.Scan(0L, Hidden, x.Id).Over(w) }).ToList();
        long[] sums = new long[3];
        Assert.Equal(Items.Select(x => (x.Id / 3 + 1L, sums[x.Id % 3] += x.Id * 2, sums[x.Id % 3] / 2)), rows.Select(static r => (r.Number, r.Sum, r.Own)));
    }

    private static long Hidden(ref long sum, int id) => sum += id;

    /// <summary>A null for a parameter without room for one: null, no call, the state as it was. A null for the first state: null for its partition, whatever its other rows hold.</summary>
    [Fact]
    public void ANull_LeavesTheStateAsItIs()
    {
        (int Key, int Id, long? Seed, int? Value)[] rows = [(1, 1, 10, 1), (1, 2, null, null), (1, 3, 5, 3), (2, 1, null, 1), (2, 2, 7, 2), (3, 1, 1, null), (3, 2, 9, 2)];
        Kaminari.Sql.SqlCatalog catalog = Scans.Catalog();
        catalog.Add("t", rows.Select(static r => new { r.Key, r.Id, r.Seed, r.Value }).AsQuery());
        Assert.Equal([11, null, 14, null, null, null, 3], catalog.Query("SELECT known(Seed, Value) OVER (PARTITION BY Key ORDER BY Id) FROM t ORDER BY Key, Id").ToList<long?>());
        Assert.Equal([null], catalog.Query("SELECT DISTINCT known(NULL, Value) OVER (ORDER BY Id) FROM t").ToList<long?>());
        Assert.Empty(catalog.Query("SELECT known(Seed, Value) OVER (ORDER BY Id) FROM t WHERE Id > 5").ToList<long?>());
    }

    /// <summary>What a step throws is the query's failure as it is, that of the first partition of the threads'; it runs under the culture of whoever runs the query, for rows left out behind it too.</summary>
    [Fact]
    public void WhatItThrows_ComesOutAsItIs()
    {
        Assert.Equal("no stock at all", Assert.Throws<InvalidOperationException>(() => Items.AsQuery().Select(static x => new { x.Id, V = Window.Scan(0.0, Scans.PerUnit, x.Id % 900).Over(Window.PartitionBy(x.Small).OrderBy(x.Id)) }).Where(static x => x.Id == 7).ToList()).Message);
        CultureInfo before = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");
            ScanStep<int, double, string> shown = static (ref int count, double price) => $"{++count}: {price:N1}";
            Assert.Equal(Items.Select(static x => $"1: {x.Price:N1}"), Items.AsQuery().OrderBy(static x => x.Id).Select(x => Window.Scan(0, shown, x.Price).Over(Window.PartitionBy(x.Id).OrderBy(x.Id))).ToList());
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    public sealed class Counter { public int Count { get; set; } }

    private static int Counted(ref Counter counter, int id) => counter.Count += id;

    [Fact]
    public void WhatIsNoStep_IsRefused()
    {
        IQueryable<Item> items = Items.AsQuery();
        Refused(() => items.Select(static x => Window.Scan(new Counter(), Counted, x.Id).Over(x.Small)).ToList(), "The state of Window.Scan is a", "a struct of those");
        Refused(() => items.Select(static x => Window.Scan(0.0, Scans.Ordered, x.Price, 3).Over(Window.PartitionBy(x.Small).OrderBy(x.Id).Rows(-1, 0))).ToList(), "its window has no Rows, Groups or Range");
        Refused(() => items.Select(static x => Window.Scan(0, count => count + x.Tags.Length + new Counter { Count = x.Id }.Count).Over(x.Small)).ToList(), "");
        Assert.Contains("stands within one alone", Assert.Throws<InvalidOperationException>(static () => Window.Scan(0, static x => x)).Message);

        static void Refused(Action query, params string[] parts)
        {
            Exception error = Assert.ThrowsAny<Exception>(query);
            Assert.True(error is ArgumentException or NotSupportedException, error.ToString());
            Assert.All(parts, part => Assert.Contains(part, error.Message));
        }
    }

    [Theory]
    [InlineData("SELECT known(0, Id) FROM items", "known(0, Id)", "known() goes from row to row, and needs a window to say which come after which")]
    [InlineData("SELECT known(0, Id) OVER (PARTITION BY Small) FROM items", "known(0, Id) OVER (PARTITION BY Small)", "known() needs ORDER BY in its window")]
    [InlineData("SELECT known(0, Id) OVER (ORDER BY Id ROWS 2 PRECEDING) FROM items", "ROWS 2 PRECEDING", "known() goes through the whole partition, from its first row to its last: its window has no frame")]
    [InlineData("SELECT known(0) OVER (ORDER BY Id) FROM items", "known(0) OVER (ORDER BY Id)", "known() takes 2 argument(s), not 1")]
    [InlineData("SELECT known(0, Name) OVER (ORDER BY Id) FROM items", "Name", "Argument 2 of known() is of type INTEGER, not VARCHAR")]
    [InlineData("SELECT Id FROM items WHERE known(0, Id) OVER (ORDER BY Id) > 5", "known(0, Id) OVER (ORDER BY Id)", "Window functions are not allowed in WHERE")]
    public void InSql_AFunctionWithAState_NeedsItsWindow(string sql, string place, string reason)
    {
        SqlException error = Assert.Throws<SqlException>(() => Scans.Catalog().Query(sql));
        Assert.Equal((place, reason), (sql.Substring(error.Span.Start, error.Span.Length), error.Reason));
    }

    /// <summary>A state alone, by a lambda: numbers from one on.</summary>
    [Fact]
    public void AFunctionOfItsStateAlone_IsOne()
    {
        Kaminari.Sql.SqlCatalog catalog = Scans.Catalog();
        catalog.AddFunction("counting", static (ref int next) => next++);
        Assert.Equal([5, 6, 7], catalog.Query("SELECT counting(5) OVER (ORDER BY Id) FROM items WHERE Id < 3 ORDER BY Id").ToList<int>());
    }

    [Fact]
    public void AFunctionOfAnObjectAsAState_IsRefusedAsItIsAdded() =>
        Assert.Contains("its state 'counter' is a", Assert.Throws<ArgumentException>(static () => new Kaminari.Sql.SqlCatalog().AddFunction("counted", Counted)).Message);
}
