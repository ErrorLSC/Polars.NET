using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Times of day in SQL, over rows and parameters of .NET's types. (What DuckDB says of them: <c>SqlCases</c>.)</summary>
public sealed class SqlTypeTests
{
    public sealed record Shift(int Id, TimeOnly Start, TimeOnly? End, DateTime At, string? Text);

    /// <summary>More values than a list is read as one of: a table is made of them.</summary>
    private const int Many = 3000;

    private static readonly Shift[] Shifts =
    [
        .. Enumerable.Range(0, 100).Select(static i => new Shift(i, new TimeOnly(i * 37 % 24, i * 7 % 60, i % 60).Add(TimeSpan.FromTicks(i % 3)),
            i % 6 == 0 ? null : new TimeOnly(i * 11 % 24, 30), new DateTime(1969, 12, 1).AddMinutes(i * 777.5), i % 4 == 0 ? null : $"{i * 5 % 24:00}:30")),
    ];

    private static SqlCatalog Catalog()
    {
        SqlCatalog catalog = new();
        catalog.Add("shifts", Shifts.AsQuery());
        return catalog;
    }

    private static List<int> Ids(string condition, params ReadOnlySpan<(string, object?)> parameters) => Catalog().Query("SELECT id FROM shifts WHERE " + condition + " ORDER BY id", parameters).ToList<int>();

    private static IEnumerable<int> Where(Func<Shift, bool> condition) => Shifts.Where(condition).Select(static s => s.Id);

    [Fact]
    public void ATimeOfDay_IsComparedToTheTick()
    {
        TimeOnly some = Shifts[5].Start; // two ticks past the second
        Assert.Equal(2, some.Ticks % 10);
        Assert.Equal(Where(s => s.Start == some), Ids("start = @t", ("t", some)));
        Assert.Equal(Where(s => s.Start == some), Ids($"start = '{some:HH:mm:ss.fffffff}'"));
        Assert.Equal(Where(s => s.Start < some), Ids($"start < TIME '{some:HH:mm:ss.fffffff}'"));
        Assert.Equal(Where(s => s.Start >= some), Ids("start >= @t", ("t", some)));
        Assert.Equal(Where(static s => s.End > s.Start), Ids("\"End\" > start"));
        Assert.Equal(Where(static s => s.Text is not null && TimeOnly.Parse(s.Text) < s.Start), Ids("text < start")); // a text is read as a time
        Assert.Equal(Where(static s => TimeOnly.FromDateTime(s.At) < s.Start), Ids("at::TIME < start"));
        SqlCatalog catalog = Catalog();
        Assert.Equal(Shifts.Select(static s => (s.Id, $"{s.Start:HH:mm:ss.FFFFFFF}", TimeOnly.FromDateTime(s.At))), catalog.Query("SELECT id, start::VARCHAR, at::TIME FROM shifts ORDER BY id").ToList<(int, string, TimeOnly)>());
        Assert.Equal([(Shifts.Min(static s => s.Start), Shifts.Max(static s => s.End))], catalog.Query("SELECT min(start), max(\"End\") FROM shifts").ToList<(TimeOnly, TimeOnly?)>());
        Assert.Equal(from a in Shifts join b in Shifts on a.End equals b.End where a.End != null orderby a.Id, b.Id select (a.Id, b.Id),
            catalog.Query("SELECT a.id, b.id FROM shifts a JOIN shifts b ON a.\"End\" = b.\"End\" ORDER BY 1, 2").ToList<(int, int)>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AList_OfTimes(bool many)
    {
        TimeOnly[] times = [.. many ? Enumerable.Range(0, Many).Select(static i => new TimeOnly(2, 0).Add(TimeSpan.FromMilliseconds(i + 0.5))) : [], new(11, 30), new(22, 30)];
        Assert.Equal(Where(static s => s.End == new TimeOnly(11, 30) || s.End == new TimeOnly(22, 30)), Ids("\"End\" IN @t", ("t", times)));
        Assert.Equal(Where(static s => s.End != null && s.End != new TimeOnly(11, 30) && s.End != new TimeOnly(22, 30)), Ids("\"End\" NOT IN @t", ("t", times.Select(static t => (TimeOnly?)t))));
    }

    [Fact]
    public void ATimeOfDay_GoesRoundAtMidnight()
    {
        List<(TimeOnly, TimeOnly, TimeSpan)> rows = Catalog().Query("SELECT start + @by, start - INTERVAL '20 hours', start - TIME '12:00' FROM shifts ORDER BY id", ("by", TimeSpan.FromHours(5.25))).ToList<(TimeOnly, TimeOnly, TimeSpan)>();
        Assert.Equal(Shifts.Select(static s => (s.Start.AddHours(5.25), s.Start.AddHours(-20))), rows.Select(static r => (r.Item1, r.Item2)));
        // (An interval counts microseconds, those begun.)
        Assert.Equal(Shifts.Select(static s => s.Start.Ticks / 10 - TimeSpan.TicksPerHour / 10 * 12), rows.Select(static r => r.Item3.Ticks / 10));
        Assert.Equal(["00:30:00", "24"], Catalog().Query("SELECT (TIME '23:30' + INTERVAL '1 hour')::VARCHAR UNION ALL SELECT '24'").ToList<string>());
    }

    [Theory]
    [InlineData("start = '24:00'", "'24:00' is not a time of day")]
    [InlineData("start = TIME '9:00'", "Write times as 'HH:MM'")]
    [InlineData("start::INTEGER = 1", "Cannot cast TIME to INTEGER")]
    [InlineData("id::TIME = start", "make_time(h, m, s)")]
    [InlineData("start = at", "Cannot compare TIME and TIMESTAMP")]
    [InlineData("year(start) = 1", "does not read YEAR of a time of day")]
    [InlineData("date_diff('day', start, start) = 1", "counts no DAY between times of day")]
    [InlineData("date_diff('hour', start, at) = 1", "between two times of day")]
    [InlineData("start * 2 = start", "'*' needs a number")]
    public void WhatATimeOfDayIsNot_IsRefused(string condition, string message) => Assert.Contains(message, Assert.Throws<SqlException>(() => Ids(condition)).Message);

    [Fact]
    public void ATextThatIsNoTime_FailsOnItsRow()
    {
        Assert.Contains("The text '5:30' is no time of day", Assert.Throws<InvalidCastException>(() => Ids("substr(text, 2) = start")).Message);
        Assert.Contains("make_time(24, 0, 1.5): there is no such time of day", Assert.Throws<InvalidOperationException>(() => Ids("make_time(24, id, 1.5) = start")).Message);
        Assert.Empty(Ids("TRY_CAST(substr(text, 2) AS TIME) = start"));
    }
}
