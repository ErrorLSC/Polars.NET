using Polars.CSharp;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Linq.Tests;

/// <summary>Queries that the relational optimizer rewrites return what LINQ to Objects returns, in the same order.</summary>
public class LinqRelationalRewriteParityTests
{
    public record Sale(long Customer, int Date, long Ticket, long? Quantity, decimal Amount);
    public record Return(long ReturnedTicket);
    public record Customer(long CustomerId, string Name);
    public record Day(int DayId, int Year);

    private static readonly Sale[] Sales =
    [
        .. Enumerable.Range(0, 400).Select(i => new Sale(i % 7, i % 11, i % 13, i % 5 == 0 ? null : i % 9, i * 0.25m)),
    ];
    private static readonly Return[] Returns = [new(1), new(4), new(9)];
    private static readonly Customer[] Customers = [new(5, "eve"), new(1, "ann"), new(3, "bob"), new(6, "ann"), new(0, "cid")];
    private static readonly Day[] Days = [.. Enumerable.Range(0, 11).Select(i => new Day(i, 2000 + i % 3))];

    [Fact]
    public void Count_of_non_null_values_guards_a_sum()
    {
        var rows = Sales.Concat([new Sale(99, 0, 0, null, 0m), new Sale(99, 1, 0, null, 0m)]).ToArray();
        using var df = DataFrame.FromRows(rows);

        var native = df.AsQueryable(rows)
            .GroupBy(s => s.Customer)
            .Select(g => new { g.Key, N = g.Count(s => s.Quantity != null), Total = g.Count(s => s.Quantity != null) > 0 ? g.Sum(s => s.Quantity) : null })
            .ToList();
        var expected = rows
            .GroupBy(s => s.Customer)
            .Select(g => new { g.Key, N = g.Count(s => s.Quantity != null), Total = g.Count(s => s.Quantity != null) > 0 ? g.Sum(s => s.Quantity) : null })
            .ToList();

        Assert.Equal(expected, native);
        Assert.Contains(native, x => x.Key == 99 && x.N == 0 && x.Total == null);
    }

    [Fact]
    public void Unmatched_rows_of_a_left_join_before_a_filtered_join()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfR = DataFrame.FromRows(Returns);
        using var dfD = DataFrame.FromRows(Days);

        var query = from s in dfS.AsQueryable(Sales)
                      join r in dfR.AsQueryable(Returns) on s.Ticket equals r.ReturnedTicket into rs
                      from r in rs.DefaultIfEmpty()
                      join d in dfD.AsQueryable(Days).Where(d => d.Year == 2001) on s.Date equals d.DayId
                      where r == null
                      group s by new { d.Year, s.Customer } into g
                      select new { g.Key.Year, g.Key.Customer, N = g.LongCount() };
        var expected = (from s in Sales
                        join r in Returns on s.Ticket equals r.ReturnedTicket into rs
                        from r in rs.DefaultIfEmpty()
                        join d in Days.Where(d => d.Year == 2001) on s.Date equals d.DayId
                        where r == null
                        group s by new { d.Year, s.Customer } into g
                        select new { g.Key.Year, g.Key.Customer, N = g.LongCount() }).ToList();

        Assert.Contains("ANTI JOIN", query.Explain());
        Assert.Equal(expected, query.ToList());
    }

    public record ReasonedReturn(long ReturnedTicket, int Reason, long Refund);
    public record ReturnReason(int ReasonId, string Label);

    [Fact]
    public void Inner_join_on_a_right_column_rejects_unmatched_rows_of_a_left_join()
    {
        ReasonedReturn[] returns = [new(1, 2, 10), new(1, 3, 20), new(4, 2, 30), new(9, 7, 40)];
        ReturnReason[] reasons = [new(2, "wrong"), new(3, "late")];
        using var dfS = DataFrame.FromRows(Sales);
        using var dfR = DataFrame.FromRows(returns);
        using var dfL = DataFrame.FromRows(reasons);

        var query = from s in dfS.AsQueryable(Sales)
                    join r in dfR.AsQueryable(returns) on s.Ticket equals r.ReturnedTicket into rs
                    from r in rs.DefaultIfEmpty()
                    join l in dfL.AsQueryable(reasons) on r.Reason equals l.ReasonId
                    select new { s.Customer, s.Ticket, r.Refund, l.Label };
        var expected = (from s in Sales
                        join r in returns on s.Ticket equals r.ReturnedTicket into rs
                        from r in rs.DefaultIfEmpty()
                        join l in reasons on r == null ? -1 : r.Reason equals l.ReasonId
                        select new { s.Customer, s.Ticket, r!.Refund, l.Label }).ToList();

        Assert.DoesNotContain("LEFT JOIN", query.Explain());
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Guarded_sum_is_tested_after_the_join()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfD = DataFrame.FromRows(Days);

        var query = from s in dfS.AsQueryable(Sales)
                    join d in dfD.AsQueryable(Days) on s.Date equals d.DayId
                    group new { s, d } by d.Year into g
                    select new { g.Key, Early = g.Sum(x => x.d.DayId < 4 ? (decimal?)x.s.Amount : null) };
        var expected = (from s in Sales
                        join d in Days on s.Date equals d.DayId
                        group new { s, d } by d.Year into g
                        select new { g.Key, Early = g.Sum(x => x.d.DayId < 4 ? (decimal?)x.s.Amount : null) }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Guarded_sum_behind_a_leading_dimension_carries_the_tested_column()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfC = DataFrame.FromRows(Customers);
        using var dfD = DataFrame.FromRows(Days);

        var query = from d in dfD.AsQueryable(Days).Where(d => d.Year >= 2001)
                    join s in dfS.AsQueryable(Sales) on d.DayId equals s.Date
                    join c in dfC.AsQueryable(Customers) on s.Customer equals c.CustomerId
                    group new { s, d } by c.Name into g
                    select new { g.Key, Y1 = g.Sum(x => x.d.Year == 2001 ? (decimal?)x.s.Amount : null), Y2 = g.Sum(x => x.d.Year == 2002 ? (decimal?)x.s.Amount : null) };
        var expected = (from d in Days.Where(d => d.Year >= 2001)
                        join s in Sales on d.DayId equals s.Date
                        join c in Customers on s.Customer equals c.CustomerId
                        group new { s, d } by c.Name into g
                        select new { g.Key, Y1 = g.Sum(x => x.d.Year == 2001 ? (decimal?)x.s.Amount : null), Y2 = g.Sum(x => x.d.Year == 2002 ? (decimal?)x.s.Amount : null) }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Mean_of_integers_is_null_for_a_group_without_values()
    {
        Sale[] rows = [.. Sales, new Sale(99, 0, 0, null, 0m), new Sale(99, 1, 0, null, 0m)];
        Customer[] customers = [.. Customers, new(99, "zed")];
        using var dfS = DataFrame.FromRows(rows);
        using var dfC = DataFrame.FromRows(customers);

        var query = from s in dfS.AsQueryable(rows)
                    join c in dfC.AsQueryable(customers) on s.Customer equals c.CustomerId
                    group s by c.Name into g
                    select new { g.Key, Mean = g.Average(x => (double?)x.Quantity) };
        var expected = (from s in rows
                        join c in customers on s.Customer equals c.CustomerId
                        group s by c.Name into g
                        select new { g.Key, Mean = g.Average(x => (double?)x.Quantity) }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        var actual = query.ToList();
        Assert.Equal(expected.Select(x => x.Key), actual.Select(x => x.Key));
        Assert.Equal(expected.Select(x => x.Mean is null), actual.Select(x => x.Mean is null));
        foreach (var (e, a) in expected.Zip(actual))
            if (e.Mean is { } mean) Assert.Equal(mean, a.Mean!.Value, 1e-9);
        Assert.Contains(actual, x => x.Key == "zed" && x.Mean == null);
    }

    [Fact]
    public void Sum_of_small_long_literals_needs_no_overflow_check()
    {
        using var df = DataFrame.FromRows(Sales);

        var query = df.AsQueryable(Sales).GroupBy(s => s.Customer).Select(g => new { g.Key, N = g.Sum(s => s.Date < 4 ? 1L : 0L) });
        var expected = Sales.GroupBy(s => s.Customer).Select(g => new { g.Key, N = g.Sum(s => s.Date < 4 ? 1L : 0L) }).ToList();

        Assert.DoesNotContain("4294967296", query.Explain());
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Sum_of_large_long_literals_still_overflows()
    {
        using var df = DataFrame.FromRows(Sales);

        var query = df.AsQueryable(Sales).GroupBy(s => s.Customer).Select(g => new { g.Key, N = g.Sum(s => s.Date < 40 ? long.MaxValue : 0L) });

        Assert.Throws<OverflowException>(() => query.ToList());
    }

    [Fact]
    public void Checked_sum_of_ints_aggregates_before_the_dimension_join()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfC = DataFrame.FromRows(Customers);

        var query = from s in dfS.AsQueryable(Sales)
                      join c in dfC.AsQueryable(Customers) on s.Customer equals c.CustomerId
                      group s by c.Name into g
                      select new { g.Key, Total = g.Sum(s => s.Date), Tickets = g.Sum(s => s.Ticket) };
        var expected = (from s in Sales
                        join c in Customers on s.Customer equals c.CustomerId
                        group s by c.Name into g
                        select new { g.Key, Total = g.Sum(s => s.Date), Tickets = g.Sum(s => s.Ticket) }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Checked_sum_aggregated_early_overflows_on_the_total()
    {
        // Each customer's sum fits an int; "ann" has two customers, whose total does not.
        Sale[] sales = [.. Enumerable.Range(0, 40).Select(i => new Sale(i % 2 == 0 ? 1 : 6, int.MaxValue / 30, i, null, 0m))];
        using var dfS = DataFrame.FromRows(sales);
        using var dfC = DataFrame.FromRows(Customers);

        var query = from s in dfS.AsQueryable(sales)
                      join c in dfC.AsQueryable(Customers) on s.Customer equals c.CustomerId
                      group s by c.Name into g
                      select new { g.Key, Total = g.Sum(s => s.Date) };

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Throws<OverflowException>(() => sales.Join(Customers, s => s.Customer, c => c.CustomerId, (s, c) => new { s, c }).GroupBy(p => p.c.Name).Select(g => g.Sum(p => p.s.Date)).ToList());
        Assert.Throws<OverflowException>(() => query.ToList());
    }

    [Fact]
    public void Channels_summed_beside_a_zero_merge_into_one_grouping()
    {
        using var df = DataFrame.FromRows(Sales);

        var query = df.AsQueryable(Sales).Where(s => s.Date < 5).GroupBy(s => s.Customer).Select(g => new { g.Key, A = g.Sum(s => s.Amount), B = 0m })
            .Concat(df.AsQueryable(Sales).Where(s => s.Date >= 5).GroupBy(s => s.Customer).Select(g => new { g.Key, A = 0m, B = g.Sum(s => s.Amount) }))
            .GroupBy(x => x.Key).Select(g => new { g.Key, A = g.Sum(x => x.A), B = g.Sum(x => x.B) });
        var expected = Sales.Where(s => s.Date < 5).GroupBy(s => s.Customer).Select(g => new { g.Key, A = g.Sum(s => s.Amount), B = 0m })
            .Concat(Sales.Where(s => s.Date >= 5).GroupBy(s => s.Customer).Select(g => new { g.Key, A = 0m, B = g.Sum(s => s.Amount) }))
            .GroupBy(x => x.Key).Select(g => new { g.Key, A = g.Sum(x => x.A), B = g.Sum(x => x.B) }).ToList();

        Assert.Equal(1, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }

    public record Order(int Id, int ItemId);
    public record Item(int Id, string Name);

    [Fact]
    public void Unmatched_rows_of_a_left_join_on_keys_of_one_name_are_an_anti_join()
    {
        Order[] orders = [new(1, 10), new(2, 11), new(3, 12), new(4, 10)];
        Item[] items = [new(10, "a"), new(12, "c")];
        using var dfO = DataFrame.FromRows(orders);
        using var dfI = DataFrame.FromRows(items);

        var query = from o in dfO.AsQueryable(orders)
                      join i in dfI.AsQueryable(items) on o.ItemId equals i.Id into its
                      from i in its.DefaultIfEmpty()
                      where i == null
                      select o.Id;

        Assert.Contains("ANTI JOIN", query.Explain());
        Assert.Equal([2], query.ToList());
    }

    [Fact]
    public void A_guarded_member_of_a_missing_side_joined_again_makes_the_left_join_inner()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfC = DataFrame.FromRows(Customers);
        using var dfD = DataFrame.FromRows(Days);

        var query = from s in dfS.AsQueryable(Sales)
                      join c in dfC.AsQueryable(Customers) on s.Customer equals c.CustomerId into cs
                      from c in cs.DefaultIfEmpty()
                      join d in dfD.AsQueryable(Days) on s.Date equals d.DayId
                      join e in dfD.AsQueryable(Days) on (c == null ? null : (long?)c.CustomerId) equals (long?)e.DayId
                      select new { s.Ticket, d.Year, E = e.Year };
        var expected = (from s in Sales
                        join c in Customers on s.Customer equals c.CustomerId into cs
                        from c in cs.DefaultIfEmpty()
                        join d in Days on s.Date equals d.DayId
                        join e in Days on (c == null ? null : (long?)c.CustomerId) equals (long?)e.DayId
                        select new { s.Ticket, d.Year, E = e.Year }).ToList();

        Assert.DoesNotContain("LEFT JOIN", query.Explain());
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Tables_that_both_have_an_Id_aggregate_before_the_dimension_join()
    {
        Order[] orders = [.. Enumerable.Range(0, 200).Select(i => new Order(i, i % 13))];
        Item[] items = [.. Enumerable.Range(0, 10).Select(i => new Item(i, i % 3 == 0 ? "a" : "b"))];
        using var dfO = DataFrame.FromRows(orders);
        using var dfI = DataFrame.FromRows(items);

        var query = from o in dfO.AsQueryable(orders)
                      join i in dfI.AsQueryable(items) on o.ItemId equals i.Id
                      group o by new { i.Name, i.Id } into g
                      select new { g.Key.Name, g.Key.Id, N = g.Count(), Top = g.Max(o => o.Id) };
        var expected = (from o in orders
                        join i in items on o.ItemId equals i.Id
                        group o by new { i.Name, i.Id } into g
                        select new { g.Key.Name, g.Key.Id, N = g.Count(), Top = g.Max(o => o.Id) }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }

    public record Bought(Sale S, Customer C);

    [Fact]
    public void A_record_of_joined_rows_grouped_on_a_member_aggregates_before_the_join()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfC = DataFrame.FromRows(Customers);

        var query = dfS.AsQueryable(Sales).Join(dfC.AsQueryable(Customers), s => s.Customer, c => c.CustomerId, (s, c) => new Bought(s, c))
            .GroupBy(b => b.C.Name).Select(g => new { g.Key, Total = g.Sum(b => b.S.Date), N = g.Count() });
        var expected = Sales.Join(Customers, s => s.Customer, c => c.CustomerId, (s, c) => new Bought(s, c))
            .GroupBy(b => b.C.Name).Select(g => new { g.Key, Total = g.Sum(b => b.S.Date), N = g.Count() }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.DoesNotContain("as_struct", query.Explain());
        Assert.Equal(expected, query.ToList());
    }

    public record Dated(Sale S, Customer C, Day D);

    [Fact]
    public void A_record_built_join_by_join_grouped_on_a_member_aggregates_before_the_join()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfC = DataFrame.FromRows(Customers);
        using var dfD = DataFrame.FromRows(Days);

        var query = dfS.AsQueryable(Sales).Join(dfC.AsQueryable(Customers), s => s.Customer, c => c.CustomerId, (s, c) => new Bought(s, c))
            .Join(dfD.AsQueryable(Days), b => b.S.Date, d => d.DayId, (b, d) => new Dated(b.S, b.C, d))
            .GroupBy(x => x.C.Name).Select(g => new { g.Key, Total = g.Sum(x => x.S.Date), Years = g.Max(x => x.D.Year) });
        var expected = Sales.Join(Customers, s => s.Customer, c => c.CustomerId, (s, c) => new Bought(s, c))
            .Join(Days, b => b.S.Date, d => d.DayId, (b, d) => new Dated(b.S, b.C, d))
            .GroupBy(x => x.C.Name).Select(g => new { g.Key, Total = g.Sum(x => x.S.Date), Years = g.Max(x => x.D.Year) }).ToList();

        Assert.DoesNotContain("as_struct", query.Explain());
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }

    [Fact]
    public void Grouping_on_keys_of_two_dimensions_keeps_first_appearance_order()
    {
        using var dfS = DataFrame.FromRows(Sales);
        using var dfC = DataFrame.FromRows(Customers);
        using var dfD = DataFrame.FromRows(Days);

        var query = from c in dfC.AsQueryable(Customers)
                      join s in dfS.AsQueryable(Sales) on c.CustomerId equals s.Customer
                      join d in dfD.AsQueryable(Days).Where(d => d.Year >= 2001) on s.Date equals d.DayId
                      group s by new { c.Name, d.Year } into g
                      select new { g.Key.Name, g.Key.Year, Total = g.Sum(s => s.Amount) };
        var expected = (from c in Customers
                        join s in Sales on c.CustomerId equals s.Customer
                        join d in Days.Where(d => d.Year >= 2001) on s.Date equals d.DayId
                        group s by new { c.Name, d.Year } into g
                        select new { g.Key.Name, g.Key.Year, Total = g.Sum(s => s.Amount) }).ToList();

        Assert.Equal(2, System.Text.RegularExpressions.Regex.Count(query.Explain(), "AGGREGATE"));
        Assert.Equal(expected, query.ToList());
    }
}
