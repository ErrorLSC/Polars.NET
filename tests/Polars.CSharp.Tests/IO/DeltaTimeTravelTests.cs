#nullable enable
using Polars.NET.Core.Delta;

namespace Polars.CSharp.Tests;

/// <summary>
/// The public Delta time travel API: a table read, restored and cloned at a version (<c>long</c>) or as of a time
/// (<see cref="DateTimeOffset"/>, any offset), the two never together.
/// </summary>
public class DeltaTimeTravelTests
{
    private sealed record Row(int Id);

    private static void InDirectory(Action<string> body)
    {
        string path = Path.Combine(Path.GetTempPath(), $"delta_travel_{Guid.NewGuid():N}");
        try
        {
            body(path);
        }
        finally
        {
            if (Directory.Exists(path)) Directory.Delete(path, true);
        }
    }

    /// <summary>Versions 0 (ids 1, 2) and 1 (ids 1, 2, 3), and the time each was committed.</summary>
    private static DateTimeOffset[] TwoVersions(string path)
    {
        using (DataFrame v0 = DataFrame.From<Row>([new(1), new(2)])) v0.WriteDelta(path, mkdir: true);
        using (DataFrame v1 = DataFrame.From<Row>([new(3)])) v1.WriteDelta(path, mode: DeltaSaveMode.Append);
        return [.. DeltaKernelHistory.Read(path).OrderBy(e => e.Version).Select(e => e.Timestamp)];
    }

    private static int[] Ids(DataFrame df) => [.. df.Column("Id").ToArray<int>().Order()];

    [Fact]
    public void A_table_is_read_at_a_version_or_as_of_a_time_in_any_offset()
    {
        InDirectory(path =>
        {
            DateTimeOffset[] committed = TwoVersions(path);
            using (DataFrame v0 = DataFrame.ReadDelta(path, version: 0)) Assert.Equal([1, 2], Ids(v0));
            using (DataFrame first = DataFrame.ReadDelta(path, asOf: committed[0])) Assert.Equal([1, 2], Ids(first));
            // The same instant in another offset is the same time.
            using (LazyFrame lf = LazyFrame.ScanDelta(path, asOf: committed[0].ToOffset(TimeSpan.FromHours(9))))
            using (DataFrame tokyo = lf.Collect())
                Assert.Equal([1, 2], Ids(tokyo));
            using (DataFrame latest = DataFrame.ReadDelta(path, asOf: committed[1].AddHours(1))) Assert.Equal([1, 2, 3], Ids(latest));
            Assert.Throws<ArgumentException>(() => LazyFrame.ScanDelta(path, version: 0, asOf: committed[0]));
            Assert.Throws<ArgumentException>(() => DataFrame.ReadDelta(path, version: 0, asOf: committed[0]));
        });
    }

    [Fact]
    public void A_table_is_restored_and_cloned_as_of_a_time()
    {
        InDirectory(path =>
        {
            DateTimeOffset[] committed = TwoVersions(path);
            string clone = path + "_clone";
            try
            {
                Delta.Clone(path, clone, asOf: committed[0]);
                using (DataFrame cloned = DataFrame.ReadDelta(clone)) Assert.Equal([1, 2], Ids(cloned));
            }
            finally
            {
                if (Directory.Exists(clone)) Directory.Delete(clone, true);
            }
            long restored = Delta.Restore(path, asOf: committed[0]);
            Assert.Equal(2L, restored);
            using (DataFrame now = DataFrame.ReadDelta(path)) Assert.Equal([1, 2], Ids(now));
            // Restoring to the state it is in already commits nothing: the current version.
            Assert.Equal(2L, Delta.Restore(path, version: 2));
            Assert.Throws<ArgumentException>(() => Delta.Restore(path));
            Assert.Throws<ArgumentException>(() => Delta.Restore(path, version: 0, asOf: committed[0]));
        });
    }

    [Fact]
    public void The_change_feed_is_read_between_two_times_in_any_offset()
    {
        InDirectory(path =>
        {
            using (DataFrame v0 = DataFrame.From<Row>([new(1)])) v0.WriteDelta(path, mkdir: true);
            Delta.SetTableProperties(path, new() { [DeltaTableProperties.EnableChangeDataFeed] = "true" }); // version 1
            using (DataFrame v2 = DataFrame.From<Row>([new(2), new(3)])) v2.WriteDelta(path, mode: DeltaSaveMode.Append);
            DateTimeOffset[] committed = [.. DeltaKernelHistory.Read(path).OrderBy(e => e.Version).Select(e => e.Timestamp)];

            // From the commit of version 2, given in another offset, to now: its two inserts.
            using LazyFrame lf = Delta.ReadChangeDataFeed(path, committed[2].ToOffset(TimeSpan.FromHours(-7)));
            using DataFrame changes = lf.Collect();
            Assert.Equal([2, 3], Ids(changes));
            Assert.All(changes.Column("_change_type").ToArray<string>(), t => Assert.Equal("insert", t));
            Assert.Throws<ArgumentException>(() => Delta.ReadChangeDataFeed(path, committed[2], committed[2].AddSeconds(-1)));
        });
    }
}
