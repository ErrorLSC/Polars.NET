using Polars.CSharp;
using Polars.NET.Core.Exceptions;
using static Polars.CSharp.Polars;

namespace Polars.Config.Tests;

/// <summary>
/// Delta.SessionTimeZone: the zone the SQL expressions of a table read instants in, as Spark's session time zone
/// (serial project: the setting is process-wide).
/// </summary>
public sealed class DeltaSessionTimeZoneTests
{
    private sealed record Event(int Id, DateTimeOffset Ts, DateOnly? D);
    private sealed record Arrival(int Id, DateTimeOffset Ts);

    /// <summary>2021-03-05 04:00 UTC: 2021-03-04 20:00 in Los Angeles.</summary>
    private static readonly DateTimeOffset Instant = new(2021, 3, 5, 4, 0, 0, TimeSpan.Zero);

    private static void InZone(string zone, Action<string> body)
    {
        string path = Path.Combine(Path.GetTempPath(), $"delta_zone_{Guid.NewGuid():N}");
        string before = Delta.SessionTimeZone;
        try
        {
            Delta.SessionTimeZone = zone;
            body(path);
        }
        finally
        {
            Delta.SessionTimeZone = before;
            if (Directory.Exists(path)) Directory.Delete(path, true);
        }
    }

    private static DateOnly? GeneratedDate(string path)
    {
        Delta.CreateTable(path, PolarsSchema.From<Event>(), generatedColumns: [new DeltaGeneratedColumn("D", "CAST(Ts AS DATE)")]);
        using DataFrame rows = DataFrame.From([new Arrival(1, Instant)]);
        rows.WriteDelta(path, mode: DeltaSaveMode.Append);
        using DataFrame read = DataFrame.ReadDelta(path);
        return read.AsEnumerable<Event>().Single().D;
    }

    [Fact]
    public void Generated_columns_and_constraints_read_instants_in_the_session_zone()
    {
        Assert.Equal("UTC", Delta.SessionTimeZone);
        InZone("UTC", path => Assert.Equal(new DateOnly(2021, 3, 5), GeneratedDate(path)));
        InZone("America/Los_Angeles", path =>
        {
            Assert.Equal(new DateOnly(2021, 3, 4), GeneratedDate(path));
            Delta.AddConstraint(path, "evening", "hour(Ts) = 20");
        });
        InZone("UTC", path =>
        {
            GeneratedDate(path);
            Assert.StartsWith("1 rows in ", Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(() => Delta.AddConstraint(path, "evening", "hour(Ts) = 20")).Message);
        });
    }

    private sealed record Stamp(int Id, DateTimeOffset T);

    private static readonly DateTimeOffset Midnight = new(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private static Expr Utc(DateTimeOffset instant) => Lit(instant.UtcDateTime).Dt.ReplaceTimeZone("UTC");

    private static long Count(string path, Expr filter)
    {
        using DataFrame found = LazyFrame.ScanDelta(path).Filter(filter).Collect();
        return found.Height;
    }

    [Fact]
    public void Timestamp_partitions_without_a_zone_are_read_in_the_session_zone()
    {
        // A log a writer in Shanghai wrote (delta-spark before 3.3): 08:00 there, without the zone. Rows and file
        // skipping read it in the session time zone, both alike, so a filter finds the row.
        InZone("Asia/Shanghai", path =>
        {
            using (DataFrame df = DataFrame.From([new Stamp(1, Midnight)]))
                df.WriteDelta(path, partitionBy: Selectors.ByName("T"), mkdir: true);
            string commit = Path.Combine(path, "_delta_log", $"{0:D20}.json");
            string log = File.ReadAllText(commit);
            Assert.Contains("\"T\":\"2024-01-01T00:00:00.000000Z\"", log); // as Delta writes it since 3.3
            File.WriteAllText(commit, log.Replace("2024-01-01T00:00:00.000000Z", "2024-01-01 08:00:00"));

            Assert.Equal(Midnight, DataFrame.ReadDelta(path).AsEnumerable<Stamp>().Single().T);
            Assert.Equal(1, Count(path, Col("T") == Utc(Midnight)));
            Assert.Equal(0, Count(path, Col("T") == Utc(Midnight.AddHours(8))));

            Delta.SessionTimeZone = "UTC";
            Assert.Equal(Midnight.AddHours(8), DataFrame.ReadDelta(path).AsEnumerable<Stamp>().Single().T);
            Assert.Equal(1, Count(path, Col("T") == Utc(Midnight.AddHours(8))));
            Assert.Equal(0, Count(path, Col("T") == Utc(Midnight)));
        });
    }

    private sealed record IdOnly(int Id);

    [Fact]
    public void Convert_reads_timestamp_directories_in_the_session_zone()
    {
        // Spark's CONVERT reads a directory's timestamp in its session time zone; the log keeps the UTC instant.
        InZone("Asia/Shanghai", path =>
        {
            Directory.CreateDirectory(Path.Combine(path, "T=2024-01-01 08%3A00%3A00"));
            using (DataFrame df = DataFrame.From([new IdOnly(1)]))
                df.WriteParquet(Path.Combine(path, "T=2024-01-01 08%3A00%3A00", "f.parquet"));
            Delta.ConvertToDelta(path, partitionBy: PolarsSchema.From([("T", DataType.Datetime(TimeUnit.Microseconds, "UTC"))]), collectStatistics: false);
            Assert.Contains("\"T\":\"2024-01-01T00:00:00.000000Z\"", File.ReadAllText(Path.Combine(path, "_delta_log", $"{0:D20}.json")));
        });
        InZone("Asia/Shanghai", path =>
        {
            // Before 1973 a region zone's offset is not known here to the second: refused, not guessed.
            Directory.CreateDirectory(Path.Combine(path, "T=1950-01-01 08%3A00%3A00"));
            using (DataFrame df = DataFrame.From([new IdOnly(1)]))
                df.WriteParquet(Path.Combine(path, "T=1950-01-01 08%3A00%3A00", "f.parquet"));
            var refused = Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(() =>
                Delta.ConvertToDelta(path, partitionBy: PolarsSchema.From([("T", DataType.Datetime(TimeUnit.Microseconds, "UTC"))]), collectStatistics: false));
            Assert.Contains("before 1973", refused.Message);
            Assert.Contains("Asia/Shanghai", refused.Message);
        });
    }

    [Theory]
    [InlineData("Mars/Olympus_Mons")]
    [InlineData("Pacific Standard Time")]
    [InlineData(" ")]
    public void A_name_that_is_not_an_IANA_zone_is_refused(string zone)
    {
        Assert.ThrowsAny<ArgumentException>(() => Delta.SessionTimeZone = zone);
        Assert.Equal("UTC", Delta.SessionTimeZone);
    }
}
