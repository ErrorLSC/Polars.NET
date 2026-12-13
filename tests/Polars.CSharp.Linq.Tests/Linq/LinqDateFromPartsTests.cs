using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// <c>new DateOnly(y, m, d)</c> and <c>new DateTime(y, m, d)</c> over columns run in the engine, wherever a value may stand.
/// </summary>
public class LinqDateFromPartsTests
{
    private record Parts(int Id, int Year, int Month, int Day);
    private record Stamp(int Id, DateOnly Date);
    private record Built(int Id, DateOnly? Date, DateTime? Time);

    private static DataFrame Stamps() => DataFrame.From<Stamp>(
        [new(1, new(2025, 1, 7)), new(2, new(2024, 2, 29)), new(3, new(2025, 7, 18)), new(4, new(1969, 12, 31))]);

    private static T[] Native<T>(IQueryable<T> query)
    {
        string plan = query.Explain();
        Assert.True(plan.Contains("100% Native Pushdown]"), plan);
        return [.. query];
    }

    private static bool Exists(Parts p) => p is { Year: >= 1 and <= 9999, Month: >= 1 and <= 12, Day: >= 1 } && p.Day <= DateTime.DaysInMonth(p.Year, p.Month);

    [Fact]
    public void Every_day_is_built_as_DotNet_builds_it()
    {
        List<Parts> rows = [];
        for (int n = 0; n <= DateOnly.MaxValue.DayNumber; n += n % 400 < 3 ? 1 : 13)
        {
            var date = DateOnly.FromDayNumber(n);
            rows.Add(new(n, date.Year, date.Month, date.Day));
        }
        foreach (int year in (int[])[1, 4, 100, 400, 1600, 1900, 1970, 2000, 2023, 2024, 2100, 9999])
            for (int month = 1; month <= 12; month++)
                for (int day = 1; day <= DateTime.DaysInMonth(year, month); day++)
                    rows.Add(new(-1, year, month, day));
        using var df = DataFrame.From<Parts>(rows);

        Built[] built = Native(df.AsQueryable<Parts>().OrderBy(p => p.Id)
            .Select(p => new Built(p.Id, new DateOnly(p.Year, p.Month, p.Day), new DateTime(p.Year, p.Month, p.Day))));

        Parts[] expected = [.. rows.OrderBy(p => p.Id)];
        Assert.Equal(expected.Length, built.Length);
        for (int i = 0; i < built.Length; i++)
        {
            DateOnly date = new(expected[i].Year, expected[i].Month, expected[i].Day);
            Assert.Equal((date, date.ToDateTime(TimeOnly.MinValue)), (built[i].Date, built[i].Time));
        }
    }

    [Fact]
    public void Parts_DotNet_refuses_give_null()
    {
        int[] years = [int.MinValue, -1, 0, 1, 1900, 2023, 2024, 9999, 10000, int.MaxValue];
        int[] months = [int.MinValue, -11, 0, 1, 2, 4, 12, 13, 14, int.MaxValue];
        int[] days = [int.MinValue, -1, 0, 1, 28, 29, 30, 31, 32, 366, int.MaxValue];
        Parts[] rows = [.. from y in years from m in months from d in days select new Parts(0, y, m, d)];
        using var df = DataFrame.From<Parts>([.. rows.Select((p, i) => p with { Id = i })]);

        Built[] built = Native(df.AsQueryable<Parts>().OrderBy(p => p.Id)
            .Select(p => new Built(p.Id, new DateOnly(p.Year, p.Month, p.Day), new DateTime(p.Year, p.Month, p.Day))));

        Assert.Equal(rows.Select(p => Exists(p) ? new DateOnly(p.Year, p.Month, p.Day) : (DateOnly?)null), built.Select(b => b.Date));
        Assert.Equal(rows.Select(p => Exists(p) ? new DateTime(p.Year, p.Month, p.Day) : (DateTime?)null), built.Select(b => b.Time));
        Assert.Contains(built, b => b.Date is null);
        Assert.Contains(built, b => b.Date is not null);
    }

    [Fact]
    public void A_built_date_is_a_value_in_every_clause()
    {
        using var df = Stamps();
        var rows = df.AsQueryable<Stamp>();
        DateOnly[] newYears = [new(1969, 1, 1), new(2024, 1, 1), new(2025, 1, 1)];

        Assert.Equal([newYears[2], newYears[1], newYears[2], newYears[0]], Native(rows.OrderBy(r => r.Id).Select(r => new DateOnly(r.Date.Year, 1, 1))));
        Assert.Equal(newYears, Native(rows.Select(r => new DateOnly(r.Date.Year, 1, 1)).Distinct().OrderBy(d => d)));
        Assert.Equal(newYears, Native(rows.Select(r => new { NewYear = new DateOnly(r.Date.Year, 1, 1) }).Distinct().OrderBy(r => r.NewYear).Select(r => r.NewYear)));
        Assert.Equal([2, 4], Native(rows.Where(r => new DateOnly(r.Date.Year, 1, 1) < new DateOnly(2025, 1, 1)).OrderBy(r => r.Id).Select(r => r.Id)));
        Assert.Equal([4, 2, 1, 3], Native(rows.OrderBy(r => new DateOnly(r.Date.Year, 1, 1)).ThenBy(r => r.Id).Select(r => r.Id)));
        Assert.Equal([(newYears[0], 1), (newYears[1], 1), (newYears[2], 2)],
            Native(rows.GroupBy(r => new DateOnly(r.Date.Year, 1, 1)).OrderBy(g => g.Key).Select(g => new { g.Key, Count = g.Count() })).Select(g => (g.Key, g.Count)));
        Assert.Equal([(new(1969, 12, 1), 1969, 1), (new(2024, 2, 1), 2024, 1), (new(2025, 1, 1), 2025, 1), (new(2025, 7, 1), 2025, 1)],
            Native(from r in rows
                   group r by new { Month = new DateOnly(r.Date.Year, r.Date.Month, 1), r.Date.Year } into g
                   orderby g.Key.Month
                   select new { g.Key.Month, g.Key.Year, Count = g.Count() }).Select(g => (g.Month, g.Year, g.Count)));
    }

    [Fact]
    public void A_built_date_is_a_join_key()
    {
        using var df = Stamps();
        using var firsts = DataFrame.From<Stamp>([new(10, new(2025, 1, 1)), new(20, new(2024, 2, 1))]);

        var joined =
            from r in df.AsQueryable<Stamp>()
            join f in firsts.AsQueryable<Stamp>() on new DateOnly(r.Date.Year, r.Date.Month, 1) equals f.Date
            orderby r.Id
            select new { r.Id, First = f.Id };

        Assert.Equal([(1, 10), (2, 20)], Native(joined).Select(j => (j.Id, j.First)));
    }

    [Fact]
    public void Members_of_a_built_date_are_read()
    {
        using var df = Stamps();

        int[] weekdays = Native(df.AsQueryable<Stamp>().OrderBy(r => r.Id).Select(r => (int)new DateOnly(r.Date.Year, 1, 1).DayOfWeek).Distinct().OrderBy(d => d));

        Assert.Equal([(int)DayOfWeek.Monday, (int)DayOfWeek.Wednesday], weekdays);
    }

    /// <summary>The query of QMS that found it: the year's first weekday, in a let, ahead of a Distinct.</summary>
    [Fact]
    public void A_built_date_in_a_let_goes_on_into_other_operators()
    {
        using var df = Stamps();

        var query =
            from r in df.AsQueryable<Stamp>()
            let newYear = (int)new DateOnly(r.Date.Year, 1, 1).DayOfWeek
            select new { r.Date.Year, Shifted = newYear >= 2 && newYear <= 4 };

        Assert.Equal([(1969, true), (2024, false), (2025, true)],
            Native(query.Distinct().OrderBy(y => y.Year)).Select(y => (y.Year, y.Shifted)));
    }
}
