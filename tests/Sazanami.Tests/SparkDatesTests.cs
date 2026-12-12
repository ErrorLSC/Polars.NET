using System.Text.Json;
using System.Text.RegularExpressions;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="SparkDates"/> against Spark 4.2's casts of the same text (TestData/spark_dates/spark_dates.jsonl, made by
/// gen_spark_dates.py): every value Spark reads is read alike, every text Spark refuses is refused, except the two
/// refusals the class documents (a time without a date, a region zone before <see cref="SparkDates.FirstRegionYear"/>).
/// </summary>
public partial class SparkDatesTests
{
    /// <summary>
    /// The oracle's rows. Region zones are resolved through the system's time zones: their rows are checked on Linux
    /// only, whose tzdata is the JDK's (Windows maps ids through ICU and may refuse some; a refusal is safe, not a test).
    /// </summary>
    private static IEnumerable<(string Text, int? Date, long? Timestamp, long? Ntz)> Oracle()
    {
        foreach (string line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "TestData", "spark_dates", "spark_dates.jsonl")))
        {
            using JsonDocument row = JsonDocument.Parse(line);
            JsonElement r = row.RootElement;
            if (!OperatingSystem.IsLinux() && RegionZone().IsMatch(r.GetProperty("s").GetString()!)) continue;
            yield return (r.GetProperty("s").GetString()!, Value(r, "date") is long d ? (int)d : null, Value(r, "ts"), Value(r, "ntz"));
        }

        static long? Value(JsonElement row, string name) => row.GetProperty(name) is { ValueKind: JsonValueKind.Number } v ? v.GetInt64() : null;
    }

    [GeneratedRegex(@"^\s*T?\d{1,2}:")]
    private static partial Regex TimeOnly();

    // A zone at the end that is a region or a short id of one (not Z, an offset, UTC/GMT/UT or EST/MST/HST).
    [GeneratedRegex(@"(?<![A-Za-z])(?!(?:UTC|GMT|UT)(?:[+-]|\s*$)|(?:EST|MST|HST)\s*$)[A-Za-z][A-Za-z0-9~/._+-]+\s*$")]
    private static partial Regex RegionZone();

    [GeneratedRegex(@"^\s*[+-]?(\d+)")]
    private static partial Regex Year();

    private static bool RefusedOnPurpose(string text) =>
        TimeOnly().IsMatch(text)
        || RegionZone().IsMatch(text) && Year().Match(text) is { Success: true } y && long.Parse(y.Groups[1].Value) is < SparkDates.FirstRegionYear or > 9998;

    [Fact]
    public void Dates_are_read_as_Spark_casts_them()
    {
        List<string> wrong = [];
        foreach (var (text, date, _, _) in Oracle())
        {
            int? ours = SparkDates.TryParseDate(text, out int days) ? days : null;
            if (ours != date) wrong.Add($"{Quote(text)}: Spark {date?.ToString() ?? "null"}, ours {ours?.ToString() ?? "null"}");
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));
    }

    [Fact]
    public void Timestamps_are_read_as_Spark_casts_them()
    {
        List<string> wrong = [];
        int onPurpose = 0;
        foreach (var (text, _, timestamp, _) in Oracle())
        {
            long? ours = SparkDates.TryParseTimestamp(text, out long micros) ? micros : null;
            if (ours == timestamp) continue;
            if (ours is null && RefusedOnPurpose(text)) { onPurpose++; continue; }
            wrong.Add($"{Quote(text)}: Spark {timestamp?.ToString() ?? "null"}, ours {ours?.ToString() ?? "null"}");
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));
        Assert.InRange(onPurpose, 1, 400); // the documented refusals are there, and only a few
    }

    [Fact]
    public void Wall_times_are_read_as_Spark_casts_them()
    {
        List<string> wrong = [];
        foreach (var (text, _, _, ntz) in Oracle())
        {
            long? ours = SparkDates.TryParseTimestampNtz(text, allowZone: true, out long micros) ? micros : null;
            if (ours != ntz) wrong.Add($"{Quote(text)}: Spark {ntz?.ToString() ?? "null"}, ours {ours?.ToString() ?? "null"}");
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));
    }

    [Fact]
    public void Values_are_written_as_Spark_casts_them_to_text()
    {
        List<string> wrong = [];
        foreach (string line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "TestData", "spark_dates", "spark_dates.jsonl")))
        {
            using JsonDocument row = JsonDocument.Parse(line);
            JsonElement r = row.RootElement;
            Check(r, "date", "date_text", v => SparkDates.FormatDate(checked((int)v)));
            Check(r, "ts", "ts_text", SparkDates.FormatTimestamp);
            Check(r, "ntz", "ntz_text", SparkDates.FormatTimestamp);
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));

        void Check(JsonElement r, string value, string text, Func<long, string> format)
        {
            if (r.GetProperty(value) is not { ValueKind: JsonValueKind.Number } v) return;
            string spark = r.GetProperty(text).GetString()!, ours = format(v.GetInt64());
            if (ours != spark) wrong.Add($"{value} {v.GetInt64()}: Spark {spark}, ours {ours}");
        }
    }

    [Theory]
    [InlineData("2024-01-01 00:00:00", true)]
    [InlineData("2024-01-01T00:00:00.123456", true)]
    [InlineData("2024-01-01T00:00:00Z", false)] // Spark's JSON reader refuses a zone on a wall time
    [InlineData("2024-01-01 00:00:00 +08:00", false)]
    [InlineData("2024-01-01 00:00:00 Mars/Base", false)]
    public void Wall_times_without_zones_refuse_a_zone(string text, bool read) =>
        Assert.Equal(read, SparkDates.TryParseTimestampNtz(text, allowZone: false, out _));

    [Theory]
    [InlineData("2024-01-01T00:00:00.000Z", 1_704_067_200_000_000L)]       // Spark's statistics
    [InlineData("2024-01-01 08:00:00", 1_704_096_000_000_000L)]            // a partition value, read as UTC
    [InlineData("2024-01-01T08:00:00.000+08:00", 1_704_067_200_000_000L)]
    [InlineData("2024-1-1 8:0:0", 1_704_096_000_000_000L)]                 // unpadded, as a cast takes it
    [InlineData("2024-01-01 00:00:00 +5:3", 1_704_049_020_000_000L)]       // Spark pads ±h: and a final ±hh:m
    public void Writers_forms_are_read(string text, long micros)
    {
        Assert.True(SparkDates.TryParseTimestamp(text, out long read));
        Assert.Equal(micros, read);
    }

    // ------------------------------------------------------------------ session time zones

    /// <summary>
    /// The oracle's casts under other session time zones (spark_dates_zones.jsonl): region zones, so Linux only (see
    /// <see cref="Oracle"/>).
    /// </summary>
    private static IEnumerable<(TimeZoneInfo Zone, string Text, long? Timestamp)> ZoneOracle()
    {
        foreach (string line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "TestData", "spark_dates", "spark_dates_zones.jsonl")))
        {
            using JsonDocument row = JsonDocument.Parse(line);
            JsonElement r = row.RootElement;
            yield return (TimeZoneInfo.FindSystemTimeZoneById(r.GetProperty("zone").GetString()!), r.GetProperty("s").GetString()!,
                r.GetProperty("ts") is { ValueKind: JsonValueKind.Number } v ? v.GetInt64() : null);
        }
    }

    /// <summary>Whether text has a fixed zone of its own (Z, an offset, UTC/GMT or one of their short ids): the session zone plays no part.</summary>
    private static bool FixedZone(string text) => text.EndsWith('Z') || text.Contains('+') || text.EndsWith("UTC") || text.Contains("GMT");

    [Fact]
    public void Timestamps_without_a_zone_are_read_in_the_session_zone_as_Spark_reads_them()
    {
        if (!OperatingSystem.IsLinux()) return;
        List<string> wrong = [];
        int onPurpose = 0;
        foreach (var (zone, text, timestamp) in ZoneOracle())
        {
            long? ours = SparkDates.TryParseTimestamp(text, zone, historicOffsets: false, out long micros) ? micros : null;
            if (ours == timestamp) continue;
            if (ours is null && !FixedZone(text) && Year().Match(text) is { Success: true } y && long.Parse(y.Groups[1].Value) < SparkDates.FirstRegionYear)
            {
                onPurpose++;
                continue;
            }
            wrong.Add($"{zone.Id} {Quote(text)}: Spark {timestamp?.ToString() ?? "null"}, ours {ours?.ToString() ?? "null"}");
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));
        Assert.InRange(onPurpose, 1, 100);
    }

    [Fact]
    public void Historic_offsets_are_read_to_the_minute()
    {
        if (!OperatingSystem.IsLinux()) return;
        List<string> wrong = [];
        int rounded = 0;
        foreach (var (zone, text, timestamp) in ZoneOracle())
        {
            long? ours = SparkDates.TryParseTimestamp(text, zone, historicOffsets: true, out long micros) ? micros : null;
            if (ours == timestamp) continue;
            // .NET drops the seconds of an offset (local mean time): less than a minute off, but for a wall time in the
            // last seconds of an overlap, which that offset no longer gives back.
            if (ours is long o && timestamp is long t && (Math.Abs(o - t) < 60_000_000 || AtChange(zone, t)))
            {
                rounded++;
                continue;
            }
            wrong.Add($"{zone.Id} {Quote(text)}: Spark {timestamp?.ToString() ?? "null"}, ours {ours?.ToString() ?? "null"}");
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));
        Assert.InRange(rounded, 1, 100);
    }

    /// <summary>Whether the zone's offset changes within the minute after an instant.</summary>
    private static bool AtChange(TimeZoneInfo zone, long micros)
    {
        DateTime instant = DateTime.UnixEpoch.AddTicks(micros * 10);
        return zone.GetUtcOffset(instant) != zone.GetUtcOffset(instant.AddMinutes(1));
    }

    [Fact]
    public void A_zone_without_rules_is_read_in_every_year()
    {
        // Etc/UTC is a region by name but has one offset: zone-less text of any year reads as under UTC.
        TimeZoneInfo etc = TimeZoneInfo.FindSystemTimeZoneById("Etc/UTC");
        List<string> wrong = [];
        foreach (var (text, _, timestamp, _) in Oracle())
        {
            if (RegionZone().IsMatch(text)) continue;
            long? ours = SparkDates.TryParseTimestamp(text, etc, historicOffsets: false, out long micros) ? micros : null;
            if (ours != timestamp && !TimeOnly().IsMatch(text)) wrong.Add($"{Quote(text)}: Spark {timestamp?.ToString() ?? "null"}, ours {ours?.ToString() ?? "null"}");
        }
        Assert.True(wrong.Count == 0, string.Join('\n', wrong.Take(30)));
    }

    [Theory]
    [InlineData(0L, "1970-01-01T00:00:00.000000Z")]
    [InlineData(1_704_067_200_123_456L, "2024-01-01T00:00:00.123456Z")]
    [InlineData(-1L, "1969-12-31T23:59:59.999999Z")]
    [InlineData(-62_135_596_800_000_000L, "0001-01-01T00:00:00.000000Z")]
    [InlineData(253_402_300_800_000_000L, "+10000-01-01T00:00:00.000000Z")]
    [InlineData(-62_167_219_200_000_000L, "0000-01-01T00:00:00.000000Z")]
    public void Partition_instants_are_written_as_Delta_writes_them(long micros, string text) =>
        Assert.Equal(text, SparkDates.FormatUtcPartition(micros));

    [Theory]
    [InlineData(0L, "1970-01-01 00:00:00.000000")]
    [InlineData(1_704_067_200_123_456L, "2024-01-01 00:00:00.123456")]
    [InlineData(-1L, "1969-12-31 23:59:59.999999")]
    [InlineData(253_402_300_800_000_000L, "+10000-01-01 00:00:00.000000")]
    public void Partition_wall_times_are_written_with_all_six_digits(long micros, string text) =>
        Assert.Equal(text, SparkDates.FormatNtzPartition(micros));

    [Fact]
    public void Partition_instants_read_back()
    {
        foreach (var (text, _, timestamp, _) in Oracle())
        {
            if (timestamp is not long micros) continue;
            Assert.True(SparkDates.TryParseTimestamp(SparkDates.FormatUtcPartition(micros), out long back), text);
            Assert.Equal(micros, back);
        }
    }

    private static string Quote(string s) => "\"" + s.Replace("\t", "\\t").Replace("\n", "\\n") + "\"";
}
