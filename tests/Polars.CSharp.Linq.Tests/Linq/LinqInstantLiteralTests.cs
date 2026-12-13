using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>DateTimeOffset constants beside columns in UTC, in another time zone, and without one (read as UTC).</summary>
public class LinqInstantLiteralTests
{
    private record Event(int Id, DateTimeOffset At, DateTimeOffset? Seen);

    private static readonly DateTimeOffset Noon = new(2024, 1, 1, 12, 0, 0, TimeSpan.FromHours(8));

    private static readonly Event[] Rows = [new(1, Noon, null), new(2, Noon.AddHours(1), Noon.AddHours(2)), new(3, Noon.AddDays(-1), Noon)];

    private static DataFrame Events(string zone)
    {
        DataFrame utc = DataFrame.From<Event>(Rows);
        if (zone == "UTC") return utc;
        using (utc)
        {
            return zone is null
                ? utc.WithColumns(Polars.Col("At").Dt.ReplaceTimeZone(null), Polars.Col("Seen").Dt.ReplaceTimeZone(null))
                : utc.WithColumns(Polars.Col("At").Dt.ConvertTimeZone(zone), Polars.Col("Seen").Dt.ConvertTimeZone(zone));
        }
    }

    [Theory]
    [InlineData("UTC")]
    [InlineData("Asia/Tokyo")]
    [InlineData("America/New_York")]
    [InlineData(null)]
    public void An_instant_is_compared_as_DotNet_compares_it(string zone)
    {
        using var df = Events(zone);
        var events = df.AsQueryable<Event>().OrderBy(e => e.Id);
        DateTimeOffset cutoff = Noon;

        Assert.Equal([1], events.Where(e => e.At == cutoff).Select(e => e.Id).ToArray());
        Assert.Equal([2, 3], events.Where(e => e.At != cutoff).Select(e => e.Id).ToArray());
        Assert.Equal([2], events.Where(e => e.At > cutoff).Select(e => e.Id).ToArray());
        Assert.Equal([1, 3], events.Where(e => cutoff >= e.At).Select(e => e.Id).ToArray());
        Assert.Equal([3], events.Where(e => e.Seen <= cutoff).Select(e => e.Id).ToArray());
        Assert.Equal([1], events.Where(e => e.At >= cutoff && e.At < cutoff.AddMinutes(30)).Select(e => e.Id).ToArray());
        Assert.Equal([0.0, 1.0, -24.0], events.Select(e => new { Hours = (e.At - cutoff).TotalHours }).ToArray().Select(r => r.Hours));
        Assert.Equal([cutoff, Noon.AddHours(1), cutoff], events.Select(e => new { At = e.Id == 2 ? e.At : cutoff }).ToArray().Select(r => r.At));
        Assert.Equal([cutoff, Noon.AddHours(2), Noon], events.Select(e => new { Seen = e.Seen ?? cutoff }).ToArray().Select(r => r.Seen));
        Assert.Equal([cutoff, cutoff, cutoff], events.Select(e => new { e.Id, Cutoff = cutoff }).ToArray().Select(r => r.Cutoff));
    }
}
