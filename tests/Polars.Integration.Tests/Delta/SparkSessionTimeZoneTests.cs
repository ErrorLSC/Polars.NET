using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Skipping;
using Polars.CSharp;
using Delta = Polars.CSharp.Delta;

namespace Polars.Integration.Tests;

/// <summary>The tests that set the process-wide Delta session time zone: alone, after the others.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class DeltaSessionZoneCollection
{
    public const string Name = "Delta session time zone";
}

/// <summary>
/// A table Spark wrote in its session time zone Asia/Shanghai the way delta-spark wrote timestamp partition values
/// before 3.3 (<c>write.utcTimestampPartitionValues</c> off: the wall time there, without the zone): read with
/// Delta.SessionTimeZone set to that zone, the rows hold the instants Spark inserted, and file skipping finds them.
/// </summary>
[Collection(DeltaSessionZoneCollection.Name)]
public class SparkSessionTimeZoneTests
{
    private sealed record Stamp(int id, DateTimeOffset t);

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Partition_values_Spark_wrote_in_its_session_zone_are_read_in_the_same_zone()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_zone_{Guid.NewGuid():N}");
        string table = Path.Combine(root, "table");
        try
        {
            try
            {
                LocalSpark.Run("statements",
                    "SET spark.sql.session.timeZone=Asia/Shanghai",
                    "SET spark.databricks.delta.write.utcTimestampPartitionValues=false",
                    $"CREATE TABLE delta.`{table}` (id INT, t TIMESTAMP) USING delta PARTITIONED BY (t)",
                    // 1988-06-01 lies in Shanghai's daylight saving time (+09:00).
                    $"INSERT INTO delta.`{table}` VALUES (1, TIMESTAMP'2024-01-01 08:00:00'), (2, TIMESTAMP'1988-06-01 12:00:00')");
            }
            finally
            {
                LocalSpark.Run("statements", "SET spark.sql.session.timeZone=UTC", "RESET spark.databricks.delta.write.utcTimestampPartitionValues");
            }
            DateTimeOffset first = new(2024, 1, 1, 0, 0, 0, TimeSpan.Zero), second = new(1988, 6, 1, 3, 0, 0, TimeSpan.Zero);
            var fs = new LocalFileSystem(table);
            Assert.Equal(["1988-06-01 12:00:00", "2024-01-01 08:00:00"],
                Snapshot.Load(fs).Files.Select(f => f.PartitionValues["t"]).Order()); // the wall times, without the zone

            string before = Delta.SessionTimeZone;
            try
            {
                Delta.SessionTimeZone = "Asia/Shanghai";
                using (DataFrame read = DataFrame.ReadDelta(table).Sort("id"))
                    Assert.Equal([new Stamp(1, first), new Stamp(2, second)], read.AsEnumerable<Stamp>());
                Snapshot snapshot = Snapshot.Load(fs);
                Assert.Equal(["1988-06-01 12:00:00"], snapshot.FilesMatching(Predicate.Eq(new ColumnPath("t"), second.UtcDateTime)).Select(f => f.PartitionValues["t"]));
                Assert.Equal(["2024-01-01 08:00:00"], snapshot.FilesMatching(Predicate.Gt(new ColumnPath("t"), second.UtcDateTime)).Select(f => f.PartitionValues["t"]));

                // Read as UTC, the same text is eight hours later: the zone is the reader's to give.
                Delta.SessionTimeZone = "UTC";
                using (DataFrame read = DataFrame.ReadDelta(table).Sort("id"))
                    Assert.Equal([new Stamp(1, first.AddHours(8)), new Stamp(2, second.AddHours(9))], read.AsEnumerable<Stamp>());
                Assert.Empty(Snapshot.Load(fs).FilesMatching(Predicate.Eq(new ColumnPath("t"), second.UtcDateTime)));
            }
            finally
            {
                Delta.SessionTimeZone = before;
            }
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }
}
