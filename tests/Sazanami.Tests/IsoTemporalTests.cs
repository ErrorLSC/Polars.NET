using System.Text;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>
/// ISO 8601 text read exactly (to the nanosecond): dates, date-times with offsets, times of day, durations; what is
/// not one of these forms is refused (against .NET's own parsing of the same instants).
/// </summary>
public class IsoTemporalTests
{
    private static ReadOnlySpan<byte> U(string s) => Encoding.UTF8.GetBytes(s);

    [Theory]
    [InlineData("1970-01-01", 0)]
    [InlineData("2024-02-29", 19782)]
    [InlineData("1969-12-31", -1)]
    [InlineData("0001-01-01", -719162)]
    [InlineData("9999-12-31", 2932896)]
    public void Dates_AreDaysSinceTheEpoch(string text, int days)
    {
        Assert.True(IsoTemporal.TryParseDate(U(text), out int d));
        Assert.Equal(days, d);
    }

    [Theory]
    [InlineData("2023-02-29")]
    [InlineData("2024-13-01")]
    [InlineData("2024-1-01")]
    [InlineData("24-01-01")]
    [InlineData("0000-01-01")]
    [InlineData("2024/01/01")]
    [InlineData("2024-01-01T00:00")]
    public void NotDates_AreRefused(string text) => Assert.False(IsoTemporal.TryParseDate(U(text), out _));

    [Theory]
    [InlineData("2024-01-02T03:04:05", "2024-01-02T03:04:05Z", false)]
    [InlineData("2024-01-02 03:04:05.5", "2024-01-02T03:04:05.5Z", false)]
    [InlineData("2024-01-02t03:04", "2024-01-02T03:04:00Z", false)]
    [InlineData("2024-01-02", "2024-01-02T00:00:00Z", false)]
    [InlineData("2024-01-02T03:04:05Z", "2024-01-02T03:04:05Z", true)]
    [InlineData("2024-01-02T03:04:05+09:00", "2024-01-01T18:04:05Z", true)]
    [InlineData("2024-01-02T03:04:05-0530", "2024-01-02T08:34:05Z", true)]
    [InlineData("2024-01-02T03:04:05.123+01", "2024-01-02T02:04:05.123Z", true)]
    [InlineData("1969-12-31T23:59:59.9999999", "1969-12-31T23:59:59.9999999Z", false)]
    public void DateTimes_AreTheirInstants(string text, string utc, bool zoned)
    {
        Assert.True(IsoTemporal.TryParseDatetime(U(text), out Int128 nanos, out bool z));
        Assert.Equal(zoned, z);
        var expected = DateTimeOffset.Parse(utc, System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal((Int128)(expected.UtcTicks - DateTime.UnixEpoch.Ticks) * 100, nanos);
    }

    [Fact]
    public void Nanoseconds_AreKeptExactly()
    {
        Assert.True(IsoTemporal.TryParseDatetime(U("2024-01-02T03:04:05.123456789Z"), out Int128 nanos, out _));
        Assert.Equal(1_704_164_645_123_456_789, nanos);
    }

    [Theory]
    [InlineData("2024-01-02T25:00:00")]
    [InlineData("2024-01-02T03:04:60")]
    [InlineData("2024-01-02T03:04:05.")]
    [InlineData("2024-01-02T03:04:05.1234567890")]
    [InlineData("2024-01-02T03:04:05+24:00")]
    [InlineData("2024-01-02X03:04:05")]
    [InlineData("2024-01-02T3:04:05")]
    [InlineData("2024-01-02T03:04:05 ")]
    public void NotDateTimes_AreRefused(string text) => Assert.False(IsoTemporal.TryParseDatetime(U(text), out _, out _));

    [Theory]
    [InlineData("00:00", 0L)]
    [InlineData("03:04:05.5", 11_045_500_000_000L)]
    [InlineData("23:59:59.999999999", 86_399_999_999_999L)]
    public void Times_AreNanosecondsSinceMidnight(string text, long nanos)
    {
        Assert.True(IsoTemporal.TryParseTime(U(text), out long n));
        Assert.Equal(nanos, n);
    }

    [Theory]
    [InlineData("24:00:00")]
    [InlineData("3:04:05")]
    [InlineData("03:04:5")]
    [InlineData("03")]
    public void NotTimes_AreRefused(string text) => Assert.False(IsoTemporal.TryParseTime(U(text), out _));

    /// <summary>A cast reads months, days, hours, minutes and seconds of one digit as those of two; the parsers of files do not (above).</summary>
    [Theory]
    [InlineData("2026-6-3", "2026-06-03")]
    [InlineData("2026-06-3", "2026-06-03")]
    [InlineData("2026-6-13", "2026-06-13")]
    [InlineData("2026-6-3 9:05", "2026-06-03 09:05")]
    [InlineData("2026-06-3 9:05", "2026-06-03 09:05")]
    [InlineData("2026-06-3T19:05", "2026-06-03T19:05")]
    [InlineData("2026-06-03 9:05:07.1234567", "2026-06-03 09:05:07.1234567")]
    [InlineData("2026-12-3t9:05:07", "2026-12-03t09:05:07")]
    [InlineData("2026-6-3 9:5", "2026-06-03 09:05")]
    [InlineData("2026-6-3 9:5:7.5", "2026-06-03 09:05:07.5")]
    [InlineData("2026-06-03 09:05:7", "2026-06-03 09:05:07")]
    public void ACast_ReadsOneDigitAsTwo(string text, string padded)
    {
        Assert.True(IsoTemporal.TryParseDatetime(U(padded), out Int128 expected, out _));
        Assert.True(IsoTemporal.TryReadMoment(U(text), out Int128 nanos));
        Assert.Equal(expected, nanos);
        Assert.True(IsoTemporal.TryReadInstant(U(text), TimeZoneOffsets.For("UTC")!, out nanos));
        Assert.Equal(expected, nanos);
        if (text.Contains(':'))
        {
            Assert.True(IsoTemporal.TryReadInstant(U(text + "-05:30"), TimeZoneOffsets.For("UTC")!, out nanos));
            Assert.Equal(expected + 19_800_000_000_000L, nanos);
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("2026/6/3")]
    [InlineData("3-6-2026")]
    [InlineData("26-6-3")]
    [InlineData("2026-6")]
    [InlineData("2026-6-")]
    [InlineData("2026--6-3")]
    [InlineData("2026-6-31")]
    [InlineData("2026-13-3")]
    [InlineData("2026-0-3")]
    [InlineData("2026-006-3")]
    [InlineData("2026-6-3 ")]
    [InlineData("2026-6-3 9")]
    [InlineData("2026-6-3 24:00")]
    [InlineData("2026-6-3 9:05:")]
    [InlineData("2026-6-3 9:05:07+2")]
    [InlineData("2026-6-3 9:05:07+02:3")]
    [InlineData("2026-6-3 9:05:07.12345678")]
    [InlineData("2026-6-3 9:05:07.1234567890123456789012345678901234567890")]
    public void WhatHasNoOneReading_ACastRefuses(string text)
    {
        Assert.False(IsoTemporal.TryReadMoment(U(text), out _));
        Assert.False(IsoTemporal.TryReadInstant(U(text), TimeZoneOffsets.For("UTC")!, out _));
    }

    [Fact]
    public void ACast_ReadsATimeOfOneDigitEach()
    {
        foreach (string text in (string[])["9:05:07.5", "9:5:7.5", "09:05:7.5", "09:5:07.5"])
        {
            Assert.True(IsoTemporal.TryReadClock(U(text), out long nanos), text);
            Assert.Equal(new TimeOnly(9, 5, 7, 500).Ticks * 100, nanos);
        }
        foreach (string text in (string[])["", "9", "9:", ":05", "9:5.5", "9:05:", "9::5", "9:60", "24:00", "009:05", "9:05:07.12345678", "x:05"])
            Assert.False(IsoTemporal.TryReadClock(U(text), out _), text);
    }

    [Theory]
    [InlineData("PT1.000005S", 1_000_005_000L)]
    [InlineData("-PT1S", -1_000_000_000L)]
    [InlineData("P1DT2H3M4.5S", 93_784_500_000_000L)]
    [InlineData("P2W", 1_209_600_000_000_000L)]
    [InlineData("PT0S", 0L)]
    [InlineData("pt90m", 5_400_000_000_000L)]
    public void Durations_AreNanoseconds(string text, long nanos)
    {
        Assert.True(IsoTemporal.TryParseDuration(U(text), out Int128 n));
        Assert.Equal(nanos, n);
    }

    [Fact]
    public void DurationParts_TakeNineteenDigits()
    {
        // Nineteen nines of weeks: past a long of nanoseconds, still exact (the column's unit and range are the caller's).
        Assert.True(IsoTemporal.TryParseDuration(U("-P9999999999999999999W"), out Int128 n));
        Assert.Equal(-(Int128)9_999_999_999_999_999_999UL * 604_800_000_000_000L, n);
        Assert.False(IsoTemporal.TryParseDuration(U("PT10000000000000000000S"), out _));
    }

    [Theory]
    [InlineData("P")]
    [InlineData("PT")]
    [InlineData("P1H")]
    [InlineData("PT1D")]
    [InlineData("PT1M2H")]
    [InlineData("P1.5D")]
    [InlineData("PT1S2S")]
    [InlineData("1S")]
    public void NotDurations_AreRefused(string text) => Assert.False(IsoTemporal.TryParseDuration(U(text), out _));

    [Theory]
    [InlineData("1.02:03:04.5", 93_784_500_000_000L)]
    [InlineData("-00:00:01", -1_000_000_000L)]
    [InlineData("00:00:00.0000001", 100L)]
    [InlineData("23:59:59", 86_399_000_000_000L)]
    public void TimeSpanText_IsNanoseconds(string text, long nanos)
    {
        Assert.True(IsoTemporal.TryParseClockDuration(U(text), out Int128 n));
        Assert.Equal(nanos, n);
        Assert.Equal(TimeSpan.ParseExact(text, "c", System.Globalization.CultureInfo.InvariantCulture).Ticks * 100L, n);
    }

    [Theory]
    [InlineData("12")]
    [InlineData("PT1S")]
    [InlineData("01:02:03x")]
    [InlineData("")]
    public void NotTimeSpanText_IsRefused(string text) => Assert.False(IsoTemporal.TryParseClockDuration(U(text), out _));

    private static string Written(int length, Span<byte> room) => Encoding.ASCII.GetString(room[..length]);

    [Fact]
    public void Clocks_Digits_AndOffsets_AreWrittenAsDotNetWritesThem()
    {
        Span<byte> room = stackalloc byte[32];
        var random = new Random(20261210);
        foreach (int second in ((int[])[0, 1, 59, 60, 3599, 3600, 86_399]).Concat(Enumerable.Range(0, 2000).Select(_ => random.Next(86_400))))
        {
            Assert.Equal(TimeSpan.FromSeconds(second).ToString(@"hh\:mm\:ss"), Written(IsoTemporal.FormatClock(second, room), room));
            Assert.Equal(8, IsoTemporal.FormatClock(second, room));
        }
        foreach (int count in (int[])[1, 2, 3, 4, 6, 9, 18])
            foreach (long value in ((long[])[0, 1, 9, 10, 99, 100, 123_456_789]).Concat(Enumerable.Range(0, 500).Select(_ => random.NextInt64(0, (long)Math.Pow(10, count)))))
            {
                string expected = value.ToString(System.Globalization.CultureInfo.InvariantCulture).PadLeft(count, '0');
                Assert.Equal(expected[^count..], Written(IsoTemporal.FormatDigits(value, count, room), room));
            }
        // Offsets to the nearest minute, with a colon or compact; local mean times have seconds.
        foreach ((int seconds, string colon, string compact) in ((int, string, string)[])[
            (0, "+00:00", "+0000"), (32_400, "+09:00", "+0900"), (-12_600, "-03:30", "-0330"), (33_539, "+09:19", "+0919"),
            (-30, "-00:01", "-0001"), (50_400, "+14:00", "+1400")])
        {
            Assert.Equal(colon, Written(IsoTemporal.FormatOffset(seconds, room), room));
            Assert.Equal(compact, Written(IsoTemporal.FormatOffset(seconds, room, compact: true), room));
        }
    }

    [Theory]
    [InlineData(0L, 1L, "P0D")]
    [InlineData(1L, 1L, "PT0.000000001S")]
    [InlineData(-1_500L, 1_000_000L, "-PT1.5S")]
    [InlineData(90L, 1_000_000_000L, "PT90S")]
    [InlineData(1_000_000_007L, 1L, "PT1.000000007S")]
    [InlineData(120L, 1_000L, "PT0.00012S")]
    [InlineData(long.MaxValue, 1_000_000_000L, "PT9223372036854775807S")]
    [InlineData(long.MinValue, 1_000_000_000L, "-PT9223372036854775808S")]
    [InlineData(long.MinValue, 1L, "-PT9223372036.854775808S")]
    [InlineData(long.MinValue, 1_000L, "-PT9223372036854.775808S")]
    public void Durations_AreWrittenAsIsoSeconds(long value, long unitNanos, string text)
    {
        Span<byte> room = stackalloc byte[IsoTemporal.MaxDurationBytes];
        Assert.Equal(text, Written(IsoTemporal.FormatDuration(value, unitNanos, room), room));
        // And read back to the same nanoseconds.
        Assert.True(IsoTemporal.TryParseDuration(Encoding.ASCII.GetBytes(text), out Int128 nanos));
        Assert.Equal((Int128)value * unitNanos, nanos);
    }

    [Theory]
    [InlineData(1L)]
    [InlineData(1_000L)]
    [InlineData(1_000_000L)]
    [InlineData(1_000_000_000L)]
    public void Instants_SplitFloored_IntoSecondsAndDays(long perSecond)
    {
        // Against floor division in 128 bits: before the epoch the rest stays positive.
        long[] values = [0, 1, -1, perSecond - 1, perSecond, -perSecond, -perSecond - 1, 86_400 * perSecond - 1, -86_400 * perSecond, 1_700_000_123_456_789, -62_135_596_800 * Math.Min(perSecond, 1_000_000) - 7, long.MaxValue, long.MinValue];
        foreach (long value in values)
        {
            long seconds = IsoTemporal.FloorSeconds(value, perSecond, out long rest);
            Assert.Equal(FloorDiv(value, perSecond), seconds);
            Assert.Equal((Int128)value - (Int128)seconds * perSecond, rest);
            long days = IsoTemporal.FloorDays(seconds, out int secondOfDay);
            Assert.Equal(FloorDiv(seconds, 86_400), days);
            Assert.Equal((Int128)seconds - (Int128)days * 86_400, secondOfDay);
            Assert.Equal(FloorDiv(value, 86_400_000), IsoTemporal.DaysOfMillis(value));
        }

        static long FloorDiv(long a, long b) => (long)(a / (Int128)b - (a % b < 0 ? 1 : 0));
    }
}
