using System.Globalization;
using System.Linq.Expressions;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// <c>DateTime.Date</c> is a DateTime at midnight and <c>TimeOfDay</c> a TimeSpan, whatever is done with them next; a date's
/// text in a format, and the date a text is read as, are .NET's.
/// </summary>
public class LinqDateTimeValueTests
{
    private const string Native = "[Query Plan - 100% Native Pushdown]";

    private record Row(int Id, DateTime At, DateTime? Maybe, DateTimeOffset Instant, DateOnly Day, TimeOnly Time, TimeSpan Span, int N);

    private static readonly Row[] Rows =
    [
        .. new[] { "2024-02-29 13:45:30.123456", "2023-12-31 23:59:59", "2000-01-31 00:00:00", "1969-12-31 23:59:59.999", "1900-03-01 06:07:08", "2021-03-31 12:00:00", "2021-03-31 00:30:00.5" }
            .Select(text => DateTime.Parse(text, CultureInfo.InvariantCulture))
            .Select((at, i) => new Row(i, at, i % 3 == 0 ? null : at.AddHours(i), new(at, TimeSpan.Zero), DateOnly.FromDateTime(at), TimeOnly.FromDateTime(at), TimeSpan.FromMinutes(i * 700 - 900), i)),
    ];

    private static void InCulture(string name, Action test)
    {
        var saved = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(name);
        try { test(); }
        finally { CultureInfo.CurrentCulture = saved; }
    }

    /// <summary>The values are LINQ to Objects'; with <paramref name="native"/>, without a callback.</summary>
    private static void Same<T>(Expression<Func<Row, T>> selector, bool native = true)
    {
        using var df = DataFrame.From<Row>(Rows);
        var query = df.AsQueryable<Row>().Select(selector);
        Assert.Equal(native, query.Explain().Split('\n')[0].Contains(Native));
        Assert.Equal(Rows.Select(selector.Compile()), query.ToList());
    }

    [Fact]
    public void A_date_keeps_the_hours_added_to_it()
    {
        Same(r => r.At.Date);
        Same(r => r.At.Date.AddHours(8));
        Same(r => r.At.Date.AddDays(1).AddSeconds(-1));
        Same(r => r.At.Date + TimeSpan.FromHours(5));
        Same(r => r.At.Date - r.Span);
        Same(r => r.At.Date.AddHours(r.At.Hour));
        Same(r => r.At.Date.Hour);
        Same(r => r.At.Date.ToString("yyyy-MM-dd HH:mm"));
        Same(r => r.Instant.Date.AddMinutes(5));
        Same(r => r.At.Date.AddHours(12) < r.At);
        Same(r => r.At - r.At.Date);
    }

    [Fact]
    public void A_date_is_a_key()
    {
        using var df = DataFrame.From<Row>(Rows);
        IQueryable<Row> rows = df.AsQueryable<Row>(), list = Rows.AsQueryable();
        var day = new DateTime(2021, 3, 31);

        static object[] Groups(IQueryable<Row> q) => [.. q.GroupBy(r => r.At.Date).OrderBy(g => g.Key).Select(g => new { g.Key, N = g.Count() })];
        static object[] HalfDays(IQueryable<Row> q) => [.. q.GroupBy(r => r.At.Date.AddHours(r.At.Hour / 12 * 12)).OrderBy(g => g.Key).Select(g => new { g.Key, N = g.Count() })];
        static object[] Midnights(IQueryable<Row> q) => [.. q.Join(q, a => a.At.Date, b => b.At, (a, b) => new { a.Id, Other = b.Id }).OrderBy(p => p.Id)];

        Assert.Equal(Groups(list), Groups(rows));
        Assert.Equal(HalfDays(list), HalfDays(rows));
        Assert.Equal(Midnights(list), Midnights(rows));
        Assert.Equal(2, rows.Count(r => r.At.Date == day));
        Assert.Equal(list.Max(r => r.At.Date), rows.Max(r => r.At.Date));
    }

    [Fact]
    public void The_time_of_day_is_a_time_span()
    {
        Same(r => r.At.TimeOfDay);
        Same(r => r.At.TimeOfDay > TimeSpan.FromHours(12));
        Same(r => r.At.TimeOfDay + r.Span);
        Same(r => r.At.TimeOfDay.TotalHours);
        Same(r => r.At.TimeOfDay.Minutes);
        Same(r => r.At.Date + r.At.TimeOfDay);
        Same(r => r.Instant.TimeOfDay);
        using var df = DataFrame.From<Row>(Rows);
        Assert.Equal(Rows.Max(r => r.At.TimeOfDay), df.AsQueryable<Row>().Max(r => r.At.TimeOfDay));
        Assert.Equal([0], df.AsQueryable<Row>().Where(r => r.At.TimeOfDay == new TimeSpan(0, 13, 45, 30, 123, 456)).Select(r => r.Id).ToList());
    }

    [Theory]
    [InlineData("")]
    [InlineData("en-US")]
    [InlineData("de-DE")]
    [InlineData("ja-JP")]
    public void Custom_formats_are_dotnets(string culture) => InCulture(culture, () =>
    {
        Same(r => r.At.ToString("M/d/yyyy"));
        Same(r => r.At.ToString("d.M.yy H:m:s"));
        Same(r => r.At.ToString("yyyy'T'MM \\h HH\"min\"mm"));
        Same(r => r.At.ToString("%d"));
        Same(r => r.At.ToString("yyyy-MM-dd HH:mm:ss.fff"));
        Same(r => r.At.ToString("ss.ffffff"));
        Same(r => r.Day.ToString("yyyy/M/d"));
        Same(r => r.Time.ToString("H:mm"));
        Same(r => r.At.ToString("h:mm tt, d MMM yyyy", CultureInfo.InvariantCulture));
        Same(r => r.At.ToString("100% yyyy"));
        Same(r => r.At.ToString("ss.f"), native: false);
        Same(r => r.At.ToString("HH:mm:ss.FFF"), native: false);
        Same(r => r.Instant.ToString("yyyy-MM-ddTHH:mm:sszzz"), native: false);
        Same(r => r.Span.ToString("hh\\:mm"), native: false);
    });

    [Theory]
    [InlineData("")]
    [InlineData("en-US")]
    [InlineData("de-DE")]
    [InlineData("ja-JP")]
    public void Standard_formats_are_the_cultures(string culture) => InCulture(culture, () =>
    {
        using var df = DataFrame.From<Row>(Rows);
        var rows = df.AsQueryable<Row>();
        foreach (string format in (string[])["d", "D", "f", "F", "g", "G", "m", "M", "o", "O", "r", "R", "s", "t", "T", "u", "y", "Y", ""])
        {
            Assert.Equal(Rows.Select(r => r.At.ToString(format)), rows.Select(r => r.At.ToString(format)).ToList());
            Assert.Equal(Rows.Select(r => r.Instant.ToString(format)), rows.Select(r => r.Instant.ToString(format)).ToList());
        }
        foreach (string format in (string[])["d", "D", "m", "o", "r", "y"])
            Assert.Equal(Rows.Select(r => r.Day.ToString(format)), rows.Select(r => r.Day.ToString(format)).ToList());
        foreach (string format in (string[])["t", "T", "o", "r"])
            Assert.Equal(Rows.Select(r => r.Time.ToString(format)), rows.Select(r => r.Time.ToString(format)).ToList());
    });

    [Fact]
    public void Standard_formats_with_english_names_run_in_the_engine() => InCulture("en-US", () =>
    {
        Same(r => r.At.ToString("D"));
        Same(r => r.At.ToString("g"));
        Same(r => r.At.ToString("R"));
        Same(r => r.At.ToString("s"));
        Same(r => r.Day.ToString("o"));
    });

    /// <summary>The text of what the engine does not write: by a callback, under the caller's culture.</summary>
    [Fact]
    public void Other_values_have_dotnets_text() => InCulture("de-DE", () =>
    {
        Same(r => "in " + r.Span, native: false);
        Same(r => $"{r.Instant}|{r.Id}", native: false);
        Same(r => $"{r.Id,4}|{r.At:d. MMMM}|{r.N}|{r.Span:c}", native: false);
        Same(r => string.Concat(r.Span, "/", r.Maybe), native: false);
    });

    [Fact]
    public void Dates_are_read_by_the_whole_format()
    {
        string[] texts = ["2/9/2024", "12/31/1999", "no date", "13/1/2000"];
        using var df = DataFrame.From<Text>([.. texts.Select((t, i) => new Text(i, t, $"{i + 1}:05 PM", $"5. {i + 1}. 2024"))]);
        var rows = df.AsQueryable<Text>();
        var invariant = CultureInfo.InvariantCulture;

        Assert.Equal([new(2024, 2, 9), new(1999, 12, 31), null, null], rows.Select(r => (DateTime?)DateTime.ParseExact(r.Us, "M/d/yyyy", invariant)).ToList());
        Assert.Equal([new(2024, 2, 9), new(1999, 12, 31), null, null], rows.Select(r => (DateOnly?)DateOnly.ParseExact(r.Us, "M/d/yyyy", invariant)).ToList());
        Assert.Equal([new(13, 5), new(14, 5), new(15, 5), new(16, 5)], rows.Select(r => TimeOnly.ParseExact(r.Clock, "h:mm tt", invariant)).ToList());
        Assert.Equal([1, 2, 3, 4], rows.Select(r => DateTime.ParseExact(r.German, "d'.' M'.' yyyy", invariant).Month).ToList());
    }

    /// <summary>Years of two digits belong to .NET's century (1950 to 2049), not the engine's.</summary>
    [Fact]
    public void Years_of_two_digits_are_left_to_dotnet()
    {
        using var df = DataFrame.From<Text>([new(0, "01/02/55", "", ""), new(1, "01/02/24", "", "")]);
        Assert.Equal(
            [new(1955, 1, 2), new(2024, 1, 2)],
            df.AsQueryable<Text>().Select(r => DateTime.ParseExact(r.Us, "MM/dd/yy", CultureInfo.InvariantCulture)).ToList());
    }

    /// <summary>What .NET fills in, skips or separates by the culture is not the engine's to read.</summary>
    [Fact]
    public void Dates_the_engine_reads_otherwise_are_left_to_dotnet() => InCulture("de-DE", () =>
    {
        using var df = DataFrame.From<Text>([new(0, "2024-02", " 9.2.2024", "9.2.2024")]);
        var rows = df.AsQueryable<Text>();

        Assert.Equal(new DateTime(2024, 2, 1), rows.Select(r => DateTime.ParseExact(r.Us, "yyyy-MM", null)).Single());
        Assert.Equal(new DateTime(2024, 2, 9), rows.Select(r => DateTime.ParseExact(r.Clock, "d.M.yyyy", null, DateTimeStyles.AllowLeadingWhite)).Single());
        Assert.Equal(new DateTime(2024, 2, 9), rows.Select(r => DateTime.ParseExact(r.German, "d/M/yyyy", null)).Single());
    });

    [Fact]
    public void Text_of_many_values_filters()
    {
        using var df = DataFrame.From<Row>(Rows);
        string first = $"{Rows[0].Id,4}|{Rows[0].At:d. MMMM}|{Rows[0].N}|{Rows[0].Span:c}";

        Assert.Equal([0], df.AsQueryable<Row>().Where(r => $"{r.Id,4}|{r.At:d. MMMM}|{r.N}|{r.Span:c}" == first).Select(r => r.Id).ToList());
    }

    private record Text(int Id, string Us, string Clock, string German);

    /// <summary>The time from one to the other, past midnight where the other is the next day's: it was negative.</summary>
    [Fact]
    public void Times_go_around_midnight()
    {
        var noon = new TimeOnly(12, 0);
        Same(r => r.Time - noon);
        Same(r => noon - r.Time);
        Same(r => (r.Time - noon).Hours);
        Same(r => r.Time - r.Time);
        Same(r => r.Time.AddHours(5));
        Same(r => r.Time.AddHours(-30.5));
        Same(r => r.Time.AddMinutes(90));
        Same(r => r.Time.AddMinutes(-0.5));
        Same(r => r.Time.AddHours(24) == r.Time);
        Same(r => r.Time.AddHours(13) > r.Time);
    }

    /// <summary>The engine counts them since the second.</summary>
    [Fact]
    public void Microseconds_are_since_the_millisecond()
    {
        Same(r => r.At.Millisecond);
        Same(r => r.At.Microsecond);
        Same(r => r.At.Nanosecond);
        Same(r => r.Time.Microsecond);
        Same(r => r.Instant.Microsecond);
        Same(r => r.At.Millisecond * 1000 + r.At.Microsecond);
    }

    [Fact]
    public void An_instant_moved_by_a_constant_is_one()
    {
        var since = new DateTimeOffset(2000, 2, 1, 0, 0, 0, TimeSpan.Zero);
        Same(r => r.Instant.AddDays(1) > since);
        Same(r => r.Instant.AddHours(-1.5) == since);
        Same(r => r.Instant.AddMinutes(90).AddSeconds(1));
        Same(r => r.Day.AddDays(3) > new DateOnly(2000, 2, 2));
    }

    [Fact]
    public void Spans_divide()
    {
        var hour = TimeSpan.FromHours(1);
        Same(r => r.Span / 2);
        Same(r => r.Span / 2.5);
        Same(r => r.Span / (r.N + 1.0) < hour);
        Same(r => r.Span / hour > 1);
        Same(r => (r.At - r.At.AddDays(-1)) / 4);
    }
}
