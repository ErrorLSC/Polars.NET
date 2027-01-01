using System.Linq.Expressions;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests;

/// <summary>
/// A constructor that makes one value is not a row of its arguments: the engine computes the value, or leaves it to .NET.
/// </summary>
public class LinqValueConstructionTests
{
    private record Moment(int Id, int Year, int Month, int Day, int Hour, DateTime Stamp, DateOnly Date, TimeOnly Time, TimeSpan Span, long Ticks);

    private static readonly DateTime At = new(2024, 2, 29, 13, 5, 7);

    private static readonly Moment[] Rows =
    [
        new(1, 2024, 2, 29, 13, At, new(2024, 2, 29), new(13, 5, 7), TimeSpan.FromMinutes(90), At.Ticks),
        new(2, 2025, 7, 18, 0, At.AddDays(400), new(2025, 7, 18), new(0, 0), TimeSpan.Zero, 5_000_000_000),
    ];

    private static void GivesWhatDotNetDoes<T>(Expression<Func<Moment, T>> value)
    {
        using var df = DataFrame.From<Moment>(Rows);
        Assert.Equal(Rows.Select(value.Compile()), df.AsQueryable<Moment>().OrderBy(r => r.Id).Select(value).ToArray());
    }

    [Fact]
    public void The_result_is_the_value_not_its_first_argument()
    {
        GivesWhatDotNetDoes(r => new DateTime(r.Date, r.Time));
        GivesWhatDotNetDoes(r => new DateTime(r.Year, r.Month, r.Day, r.Hour, 0, 0));
        GivesWhatDotNetDoes(r => new DateTime(r.Ticks));
        GivesWhatDotNetDoes(r => new DateTimeOffset(r.Year, r.Month, r.Day, r.Hour, 0, 0, TimeSpan.FromHours(8)));
        GivesWhatDotNetDoes(r => new TimeOnly(r.Hour, 30));
        GivesWhatDotNetDoes(r => new TimeSpan(r.Hour, 30, 0));
        GivesWhatDotNetDoes(r => new decimal(r.Hour));
        GivesWhatDotNetDoes(r => new string('x', r.Hour));
    }

    [Fact]
    public void A_value_the_engine_cannot_build_is_refused_before_other_operators()
    {
        using var df = DataFrame.From<Moment>(Rows);
        var rows = df.AsQueryable<Moment>();
        var calendar = new System.Globalization.JulianCalendar();

        Assert.Throws<PolarsPushdownException>(() => rows.Select(r => new DateTime(r.Year, r.Month, r.Day, calendar)).Distinct().ToArray());
        // As a key it is one value for each row, which .NET may make; not the columns of its arguments.
        Assert.Equal([1, 2], rows.DistinctBy(r => new TimeSpan(r.Hour, r.Day, 0)).Select(r => r.Id).ToArray());
        Assert.Equal([1], rows.DistinctBy(r => new TimeSpan(r.Hour * 0, r.Day * 0, 1)).Select(r => r.Id).ToArray());
        // An offset of the row's: the engine's own arithmetic.
        Assert.Equal(Rows.Select(r => new DateTimeOffset(r.Stamp, r.Span)).Distinct().Order(), rows.Select(r => new DateTimeOffset(r.Stamp, r.Span)).Distinct().OrderBy(t => t).ToArray());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(480)]
    [InlineData(-570)]
    [InlineData(840)]
    public void An_instant_of_a_constant_offset_runs_in_the_engine(int minutes)
    {
        var offset = TimeSpan.FromMinutes(minutes);
        GivesWhatDotNetDoes(r => new DateTimeOffset(r.Stamp, offset));

        using var df = DataFrame.From<Moment>(Rows);
        var distinct = df.AsQueryable<Moment>().Select(r => new DateTimeOffset(r.Stamp, offset)).Distinct().OrderBy(t => t);
        Assert.Contains("100% Native Pushdown]", distinct.Explain());
        Assert.Equal(Rows.Select(r => new DateTimeOffset(r.Stamp, offset)), distinct.ToArray());

        var wanted = new DateTimeOffset(At, offset);
        Assert.Equal([1], df.AsQueryable<Moment>().Where(r => new DateTimeOffset(r.Stamp, offset) == wanted).Select(r => r.Id).ToArray());
    }

    /// <summary>A column's date-times have no zone: both forms take them as UTC, whatever the machine's zone.</summary>
    [Fact]
    public void An_instant_without_an_offset_is_the_cast()
    {
        using var df = DataFrame.From<Moment>(Rows);
        var rows = df.AsQueryable<Moment>().OrderBy(r => r.Id);

        DateTimeOffset[] built = [.. rows.Select(r => new DateTimeOffset(r.Stamp))];

        Assert.Equal(Rows.Select(r => new DateTimeOffset(r.Stamp, TimeSpan.Zero)), built);
        Assert.Equal(rows.Select(r => (DateTimeOffset)r.Stamp).ToArray(), built);
    }

    [Fact]
    public void A_group_result_may_be_a_built_value()
    {
        using var df = DataFrame.From<Moment>(Rows);

        DateOnly[] days = [.. df.AsQueryable<Moment>().GroupBy(r => r.Year, (year, g) => new DateOnly(year, 1, g.Max(r => r.Day)))];

        Assert.Equal([new DateOnly(2024, 1, 29), new DateOnly(2025, 1, 18)], days.Order());
    }
}
