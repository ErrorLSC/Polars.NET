using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Table maintenance of Iceberg tables at a path through the public API, blocking and asynchronously: expiry keeps what
/// it must and deletes what only expired snapshots reached, cancellation before the commit changes nothing, and orphan
/// files are found and removed. (Against Spark: the integration tests.)
/// </summary>
public class IcebergMaintenanceTests
{
    private sealed record Row(long id, string part);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static long[] Ids(string table, long? snapshotId = null)
    {
        using DataFrame read = DataFrame.ReadIceberg(table, snapshotId);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    private static string[] Files(string table) =>
        [.. Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(table, f)).Order(StringComparer.Ordinal)];

    /// <summary>A table partitioned by part, four snapshots: two appends, an overwrite of part a, a delete.</summary>
    private static string Table(TempDirectory dir, Dictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")], properties: properties ?? []);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) rows.WriteIceberg(table);
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a")])) rows.WriteIceberg(table);
        using (DataFrame rows = DataFrame.From<Row>([new(4, "a")])) rows.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "a");
        Iceberg.Delete(table, Col("id") == 2);
        return table;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Expiry_removes_old_snapshots_and_the_files_only_they_reached(bool async)
    {
        using var dir = new TempDirectory("iceberg-maintenance-");
        string table = Table(dir);
        TableMetadata before = Metadata(table);
        string[] filesBefore = Files(table);
        long first = before.Snapshots[0].SnapshotId;
        Assert.Equal([1L, 2], Ids(table, first));

        if (async) await Iceberg.ExpireSnapshotsAsync(table, TimeSpan.Zero, retainLast: 2);
        else Iceberg.ExpireSnapshots(table, TimeSpan.Zero, retainLast: 2);

        TableMetadata after = Metadata(table);
        Assert.Equal(before.Snapshots.TakeLast(2).Select(static s => s.SnapshotId), after.Snapshots.Select(static s => s.SnapshotId));
        Assert.Equal([4L], Ids(table));
        Assert.Equal([2L, 4], Ids(table, before.Snapshots[2].SnapshotId));
        var gone = Assert.ThrowsAny<Exception>(() => Ids(table, first));
        Assert.Contains(first.ToString(System.Globalization.CultureInfo.InvariantCulture), gone.Message);
        // Deleted: the two expired lists, and the data files of 1 and 3 (overwritten), with the manifests no kept snapshot lists.
        string[] deleted = [.. filesBefore.Except(Files(table))];
        Assert.Equal(2, deleted.Count(static f => Path.GetFileName(f).StartsWith("snap-", StringComparison.Ordinal)));
        Assert.Equal(2, deleted.Count(static f => f.StartsWith("data", StringComparison.Ordinal)));
        Assert.All(deleted, f => Assert.DoesNotContain(f, Files(table)));
        Assert.Empty(Iceberg.FindOrphanFiles(table, TimeSpan.FromDays(1)));
        // Again: nothing more to expire, nothing committed.
        int version = Directory.EnumerateFiles(Path.Combine(table, "metadata"), "*.metadata.json").Count();
        Iceberg.ExpireSnapshots(table, TimeSpan.Zero, retainLast: 2);
        Assert.Equal(version, Directory.EnumerateFiles(Path.Combine(table, "metadata"), "*.metadata.json").Count());
    }

    [Fact]
    public void Expiry_deletes_a_replaced_delete_file_and_keeps_the_one_that_hides_rows()
    {
        using var dir = new TempDirectory("iceberg-maintenance-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")],
            properties: new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" });
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "a"), new(3, "b"), new(4, "b")])) rows.WriteIceberg(table);
        // One delete manifest of two delete files (one per data file), then a delete that replaces part a's: the manifest
        // is written again with part b's delete file kept.
        Iceberg.Delete(table, Col("id") == 1 | Col("id") == 3);
        string[] firstDeletes = DeleteFiles(table);
        Iceberg.Delete(table, Col("id") == 2);
        Assert.Equal(2, firstDeletes.Length);

        Iceberg.ExpireSnapshots(table, TimeSpan.Zero, retainLast: 1);

        string[] kept = DeleteFiles(table);
        Assert.Equal(2, kept.Length);
        Assert.Single(firstDeletes.Intersect(kept)); // part b's
        Assert.All(firstDeletes.Except(kept), f => Assert.False(File.Exists(Path.Combine(table, f))));
        Assert.All(kept, f => Assert.True(File.Exists(Path.Combine(table, f))));
        Assert.Equal([4L], Ids(table));
    }

    /// <summary>The position delete files the table's current snapshot holds, relative to the table.</summary>
    private static string[] DeleteFiles(string table)
    {
        TableMetadata m = Metadata(table);
        var fs = new LocalFileSystem(table);
        return [.. Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ManifestReader.ReadList(fs, m.CurrentSnapshot!.ManifestList!)
            .Where(static f => f.Content == Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ManifestContent.Deletes)
            .SelectMany(f => Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ManifestReader.ReadEntries(fs, f))
            .Where(static e => e.Status != Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.EntryStatus.Deleted)
            .Select(e => Path.GetRelativePath(table, e.FilePath.Replace("file:", "")))];
    }

    [Fact]
    public async Task A_cancelled_expiry_changes_nothing()
    {
        using var dir = new TempDirectory("iceberg-maintenance-");
        string table = Table(dir);
        string[] files = Files(table);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Iceberg.ExpireSnapshotsAsync(table, TimeSpan.Zero, 1, cancellationToken: cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Iceberg.RemoveOrphanFilesAsync(table, cancellationToken: cancelled.Token));
        Assert.Equal(files, Files(table));
        Assert.Equal(4, Metadata(table).Snapshots.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Orphan_files_are_found_and_removed_and_the_table_reads_as_before(bool async)
    {
        using var dir = new TempDirectory("iceberg-maintenance-");
        string table = Table(dir);
        DateTime old = DateTime.UtcNow.AddDays(-5);
        foreach (string rel in (string[])["data/part=a/left.parquet", "metadata/left.avro", "data/_temporary/x", "data/fresh.parquet"])
        {
            string path = Path.Combine(table, rel);
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            await File.WriteAllTextAsync(path, "x");
        }
        foreach (string path in Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories).Where(static p => !p.EndsWith("fresh.parquet", StringComparison.Ordinal)))
            File.SetLastWriteTimeUtc(path, old);

        List<string> found = async ? await Iceberg.FindOrphanFilesAsync(table) : Iceberg.FindOrphanFiles(table);
        Assert.Equal([Path.Combine(table, "data/part=a/left.parquet"), Path.Combine(table, "metadata/left.avro")], found.Order(StringComparer.Ordinal));
        Assert.Empty(Iceberg.FindOrphanFiles(table, TimeSpan.FromDays(6)));

        if (async) await Iceberg.RemoveOrphanFilesAsync(table);
        else Iceberg.RemoveOrphanFiles(table);
        Assert.All(found, f => Assert.False(File.Exists(f)));
        Assert.True(File.Exists(Path.Combine(table, "data/_temporary/x")));
        Assert.True(File.Exists(Path.Combine(table, "data/fresh.parquet")));
        Assert.Equal([4L], Ids(table));
        Assert.Equal([1L, 2], Ids(table, Metadata(table).Snapshots[0].SnapshotId));
    }

    [Fact]
    public void Refusals_name_the_table_and_the_fix()
    {
        using var dir = new TempDirectory("iceberg-maintenance-");
        string table = Table(dir, new() { ["gc.enabled"] = "false" });
        var e = Assert.Throws<IcebergException>(() => Iceberg.ExpireSnapshots(table, TimeSpan.Zero));
        Assert.Contains($"Snapshots of the table at {table} are not deleted: its property gc.enabled is 'false', which is not true", e.Message);
        Assert.Contains("Set gc.enabled to true", e.Message);
        Assert.Throws<IcebergTableNotFoundException>(() => Iceberg.ExpireSnapshots(Path.Combine(dir.Path, "none")));
        Assert.Throws<ArgumentOutOfRangeException>(() => Iceberg.RemoveOrphanFiles(table, TimeSpan.FromHours(1)));
    }
}
