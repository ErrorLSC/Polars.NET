using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>SQL's functions of dates, times and lengths of time, each with DuckDB's answer.</summary>
public sealed class SqlTimeFunctionTests
{
    [Theory]
    [InlineData("now() - ago(INTERVAL '1 day'), now() - ago('90 minutes'), ago(INTERVAL '1 month') < now(), ago(to_hours(1)) < now(), ago(NULL)", "1.00:00:00|01:30:00|true|true|NULL")]
    [InlineData("days_in_month(DATE '2024-02-10'), days_in_month(TIMESTAMP '2023-02-10 05:00:00')", "29|28")]
    [InlineData("epoch_us(TIMESTAMP '1969-12-31 23:59:59.5'), epoch_us(TIME '01:00:00'), epoch_us(INTERVAL '1 day'), epoch_ms(INTERVAL '1 day')", "-500000|3600000000|86400000000|86400000")]
    [InlineData("epoch_ns(TIMESTAMP '2021-08-03 11:59:44.123456'), epoch_ns(make_timestamp_ns(1627991984123456789)), epoch_ns(DATE '1969-12-31')", "1627991984123456000|1627991984123456789|-86400000000000")]
    [InlineData("era(DATE '2021-01-01'), era(NULL::DATE)", "1|NULL")]
    [InlineData("julian(DATE '2006-01-01'), julian(TIMESTAMP '2006-01-01 18:30:10.5')", "2453737|2453737.7709548613")]
    [InlineData("make_timestamp_ms(-1), make_timestamp(1732117793000000)", "1969-12-31 23:59:59.999|2024-11-20 15:49:53")]
    [InlineData("nanosecond(TIMESTAMP '1969-08-03 11:59:44.123456'), nanosecond(make_timestamp_ns(1627991984123456789)), nanosecond(TIME '11:59:44.5'), nanosecond(DATE '2021-08-03')", "44123456000|44123456789|44500000000|0")]
    [InlineData("to_weeks(1), to_days(2), to_hours(-5), to_minutes(90), to_microseconds(7)", "7.00:00:00|2.00:00:00|-05:00:00|01:30:00|00:00:00.0000070")]
    [InlineData("to_seconds(5.5), to_seconds(0.0000025), to_milliseconds(0.0015), to_seconds(NULL)", "00:00:05.5000000|00:00:00.0000020|00:00:00.0000020|NULL")]
    [InlineData("make_date({'day': 29, 'month': 2, 'year': 2024}), make_date(19800), make_date(-1), make_date(NULL)", "2024-02-29|2024-03-18|1969-12-31|NULL")]
    public void AnswerAsDuckDb(string calls, string answer) => Assert.Equal(answer, SqlAnswers.Of($"SELECT {calls}"));

    /// <summary>Instants by the clocks of a zone half an hour off, behind UTC, in summer time; 2:30 is an hour New York's leave out on one day, and 1:30 one they show twice on another.</summary>
    [Fact]
    public void OfAnInstant_AreTheClocks()
    {
        using SqlCatalog catalog = new() { TimeZone = "America/St_Johns" };
        Assert.Equal(["-2 -30 -9000 0 2459430.5 true"], catalog.Query("""
            SELECT timezone_hour(at) || ' ' || timezone_minute(at) || ' ' || timezone(at) || ' ' || timezone(at::TIMESTAMP) || ' ' || julian(at) || ' ' ||
                (make_timestamptz(2021, 8, 3, 12, 0, 0) = at AND make_timestamptz(epoch_us(at)) = at
                 AND make_timestamptz(2024, 3, 10, 2, 30, 0, 'America/New_York') = '2024-03-10 07:30+00' AND make_timestamptz(2024, 11, 3, 1, 30, 0, 'America/New_York') = '2024-11-03 06:30+00')
            FROM (SELECT TIMESTAMPTZ '2021-08-03 14:30:00+00' AS at)
            """).ToList<string>());
    }

    [Theory]
    [InlineData("to_hours(9223372036854775807)", "to_hours(9223372036854775807): an INTERVAL is not as long")]
    [InlineData("to_seconds('nan'::DOUBLE)", "to_seconds(NaN): an INTERVAL is not as long")]
    [InlineData("make_timestamp_ms(9223372036854775807)", "make_timestamp_ms(9223372036854775807): there is no such time")]
    [InlineData("epoch_ns(DATE '9999-12-31')", "a BIGINT does not hold its nanoseconds")]
    [InlineData("make_date({'year': 2024, 'month': 13, 'day': 1})", "make_date(2024, 13, 1): there is no such date")]
    public void WithoutAValue_FailTheQuery(string call, string message) => Assert.Contains(message, Assert.Throws<InvalidOperationException>(() => SqlAnswers.Of($"SELECT {call}")).Message);

    [Theory]
    [InlineData("epoch_us(INTERVAL '1 month')", "a month has no one length")]
    [InlineData("timezone(DATE '2021-08-03')", "timezone() takes a timestamp, not DATE")]
    [InlineData("make_date({'y': 2024, 'm': 2, 'd': 29})", "a struct of year, month and day")]
    public void OfAnotherType_AreRefused(string call, string message) => Assert.Contains(message, Assert.Throws<SqlException>(() => SqlAnswers.Of($"SELECT {call}")).Message);
}
