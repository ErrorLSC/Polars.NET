using System.Globalization;
using Pl = Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// The formats of <c>Dt.ToString</c> and <c>Str.ToDate</c>, <c>ToTime</c>, <c>ToDatetime</c> and <c>Strptime</c>: .NET's, whole
/// (one-letter parts stayed as text), or strftime patterns.
/// </summary>
public class DateFormatTests
{
    private static readonly DateTime[] Times = [new DateTime(2024, 2, 9, 13, 5, 3).AddMicroseconds(123456), new(1999, 12, 31, 0, 45, 59)];

    private static string[] Written(string format)
    {
        using var series = Pl.CreateSeries("t", Times);
        using var text = series.Dt.ToString(format);
        return text.ToArray<string>();
    }

    [Theory]
    [InlineData("M/d/yyyy")]
    [InlineData("d.M.yy H:m:s")]
    [InlineData("h:mm tt, dddd d MMM yyyy")]
    [InlineData("yyyy-MM-dd HH:mm:ss.fff")]
    [InlineData("ss.ffffff")]
    [InlineData("yyyy'T'MM \"day\" d \\d")]
    [InlineData("yyyy年M月d日")]
    [InlineData("g")]
    [InlineData("G")]
    [InlineData("f")]
    [InlineData("F")]
    [InlineData("m")]
    [InlineData("M")]
    [InlineData("y")]
    [InlineData("Y")]
    [InlineData("r")]
    [InlineData("R")]
    [InlineData("u")]
    [InlineData("d")]
    [InlineData("s")]
    [InlineData("t")]
    [InlineData("T")]
    public void Text_is_written_as_dotnet_writes_it(string format) =>
        Assert.Equal(Times.Select(t => t.ToString(format, CultureInfo.InvariantCulture)), Written(format));

    [Theory]
    [InlineData("%Y/%m/%d", "2024/02/09")]
    [InlineData("%d day", "09 day")]
    [InlineData("%Y/MM", "2024/02")]
    [InlineData("%H:%M:%S%.3f", "13:05:03.123")]
    [InlineData("YYYY/MM/DD", "2024/02/09")]
    [InlineData("iso", "2024-02-09 13:05:03.123456")]
    [InlineData("iso:strict", "2024-02-09T13:05:03.123456")]
    [InlineData("D", "Friday, February 09, 2024")]
    [InlineData("o", "2024-02-09T13:05:03")]
    public void Patterns_names_and_aliases_stay_as_they_were(string format, string expected) => Assert.Equal(expected, Written(format)[0]);

    [Theory]
    [InlineData("ss.ff", "ff")]
    [InlineData("yyy", "yyy")]
    [InlineData("yyyy g", "g")]
    [InlineData("HH:mm K", "K")]
    [InlineData("yyyy 'open", "quote")]
    [InlineData("U", "U")]
    public void A_part_the_engine_does_not_have_is_refused(string format, string part)
    {
        var refusal = Assert.Throws<FormatException>(() => Pl.Col("t").Dt.ToString(format));
        Assert.Contains(part, refusal.Message);
        Assert.Contains("strftime", refusal.Message);
    }

    [Fact]
    public void Text_is_read_by_the_whole_format()
    {
        using var dates = Pl.CreateSeries("s", (string[])["2/9/2024", "12/31/1999"]);
        using var day = dates.Str.ToDate("M/d/yyyy");
        Assert.Equal([new(2024, 2, 9), new(1999, 12, 31)], day.ToArray<DateOnly>());

        using var parsed = dates.Str.Strptime(DataType.Date, "M/d/yyyy");
        Assert.Equal([new(2024, 2, 9), new(1999, 12, 31)], parsed.ToArray<DateOnly>());

        using var clocks = Pl.CreateSeries("s", (string[])["1:05 PM", "12:45 AM"]);
        using var time = clocks.Str.ToTime("h:mm tt");
        Assert.Equal([new(13, 5), new(0, 45)], time.ToArray<TimeOnly>());

        using var moments = Pl.CreateSeries("s", (string[])["9.2.2024 7:05:03", "31.12.1999 23:45:59"]);
        using var moment = moments.Str.ToDatetime("d.M.yyyy H:mm:ss");
        Assert.Equal([new(2024, 2, 9, 7, 5, 3), new(1999, 12, 31, 23, 45, 59)], moment.ToArray<DateTime>());
    }

    [Fact]
    public void The_offset_of_a_zone_is_written()
    {
        using var series = Pl.CreateSeries("t", (DateTimeOffset[])[new(2024, 2, 9, 13, 5, 3, TimeSpan.Zero)]);
        using var text = series.Dt.ToString("yyyy-MM-ddTHH:mm:sszzz");
        Assert.Equal(["2024-02-09T13:05:03+00:00"], text.ToArray<string>());
    }
}
