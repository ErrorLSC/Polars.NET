using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="TimeZoneOffsets"/> abbreviations (chrono's %Z, as the reference engine writes them): from the TZif files'
/// local time types, local mean time before the first transition, and the footer's rule past the last transition
/// (standard and daylight time told apart).
/// </summary>
public class TimeZoneOffsetsTests
{
    private static long Utc(int year, int month, int day) => new DateTimeOffset(year, month, day, 12, 0, 0, TimeSpan.Zero).ToUnixTimeSeconds();

    [Fact]
    public void Abbreviations_FromTheFiles_TheFooter_AndFixedOffsets()
    {
        Assert.Equal("UTC", TimeZoneOffsets.For("UTC")!.AbbreviationAt(0));
        Assert.Equal("+05:30", TimeZoneOffsets.For("+05:30")!.AbbreviationAt(0));
        Assert.Equal("-03:00", TimeZoneOffsets.For("-0300")!.AbbreviationAt(0));
        TimeZoneOffsets newYork = TimeZoneOffsets.For("America/New_York")!;
        if (!newYork.HasAbbreviations) return; // no time zone database files (Windows)
        Assert.Equal("LMT", newYork.AbbreviationAt(Utc(1800, 7, 1)));
        Assert.Equal("EST", newYork.AbbreviationAt(Utc(2024, 1, 15)));
        Assert.Equal("EDT", newYork.AbbreviationAt(Utc(2024, 7, 15)));
        // Past the files' last transition: the footer's rule (EST5EDT,M3.2.0,M11.1.0).
        Assert.Equal("EST", newYork.AbbreviationAt(Utc(2100, 1, 15)));
        Assert.Equal("EDT", newYork.AbbreviationAt(Utc(2100, 7, 15)));
        Assert.Equal("EDT", newYork.AbbreviationAt(Utc(9999, 7, 15)));
        TimeZoneOffsets lordHowe = TimeZoneOffsets.For("Australia/Lord_Howe")!;
        Assert.Equal("+11", lordHowe.AbbreviationAt(Utc(2100, 1, 15)));
        Assert.Equal("+1030", lordHowe.AbbreviationAt(Utc(2100, 7, 15)));
        Assert.Equal("JST", TimeZoneOffsets.For("Asia/Tokyo")!.AbbreviationAt(Utc(2100, 7, 15)));
    }

    private static long Wall(int year, int month, int day, int hour, int minute) =>
        new DateTimeOffset(year, month, day, hour, minute, 0, TimeSpan.Zero).ToUnixTimeSeconds();

    [Fact]
    public void UtcOf_GapsRefused_RepeatedTimesInStandardTime()
    {
        TimeZoneOffsets newYork = TimeZoneOffsets.For("America/New_York")!;
        Assert.True(newYork.TryUtcOf(Wall(2024, 1, 15, 12, 0), out long winter));
        Assert.Equal(Wall(2024, 1, 15, 17, 0), winter);
        Assert.True(newYork.TryUtcOf(Wall(2024, 7, 15, 12, 0), out long summer));
        Assert.Equal(Wall(2024, 7, 15, 16, 0), summer);
        // 2024-03-10 02:30 does not exist; 2024-11-03 01:30 happens twice (EDT, then EST, standard time: 06:30Z).
        Assert.False(newYork.TryUtcOf(Wall(2024, 3, 10, 2, 30), out _));
        Assert.True(newYork.TryUtcOf(Wall(2024, 11, 3, 1, 30), out long twice));
        Assert.Equal(Wall(2024, 11, 3, 6, 30), twice);
        // Half-hour daylight time, past the files' last transition.
        TimeZoneOffsets lordHowe = TimeZoneOffsets.For("Australia/Lord_Howe")!;
        Assert.True(lordHowe.TryUtcOf(Wall(2100, 1, 15, 12, 0), out long lh));
        Assert.Equal(Wall(2100, 1, 15, 1, 0), lh);
        Assert.True(TimeZoneOffsets.For("+05:30")!.TryUtcOf(Wall(2024, 1, 1, 0, 0), out long fixedOffset));
        Assert.Equal(Wall(2023, 12, 31, 18, 30), fixedOffset);
        Assert.True(TimeZoneOffsets.For("UTC")!.TryUtcOf(123, out long utc));
        Assert.Equal(123, utc);
    }

    /// <summary>Every quarter hour of 1990–2030 in zones with daylight time agrees with <see cref="TimeZoneInfo"/>.</summary>
    [Theory]
    [InlineData("America/New_York")]
    [InlineData("Europe/Dublin")]
    [InlineData("Australia/Lord_Howe")]
    [InlineData("America/Sao_Paulo")]
    public void UtcOf_AgreesWithTimeZoneInfo(string zone)
    {
        TimeZoneOffsets offsets = TimeZoneOffsets.For(zone)!;
        TimeZoneInfo info = TimeZoneInfo.FindSystemTimeZoneById(zone);
        for (long wall = Wall(1990, 1, 1, 0, 0); wall < Wall(2030, 1, 1, 0, 0); wall += 900)
        {
            var local = DateTime.SpecifyKind(DateTime.UnixEpoch.AddSeconds(wall), DateTimeKind.Unspecified);
            bool exists = !info.IsInvalidTime(local);
            Assert.Equal(exists, offsets.TryUtcOf(wall, out long utc));
            if (exists) Assert.Equal((long)(TimeZoneInfo.ConvertTimeToUtc(local, info) - DateTime.UnixEpoch).TotalSeconds, utc);
        }
    }
}
