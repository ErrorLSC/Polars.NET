using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Commits that remove files: manifests rewritten as Java's library rewrites them, and a commit that lost to another
/// writer checked against what that writer did (a file it removes gone, a file added that may hold rows it read for,
/// deletes added while it rewrote files) before it is made again. The data files are entries only: a commit reads none.
/// </summary>
public sealed class IcebergCommitTests
{
    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);

    private static ContentFile File(string location, string name, long rows) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data, FilePath = $"{location}/data/{name}",
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = rows, FileSizeInBytes = 100 * rows,
    };

    /// <summary>An unpartitioned table at <paramref name="dir"/> with files a (2 rows) and b (3 rows), each appended alone.</summary>
    private static LocalFileSystem Table(string dir)
    {
        var fs = new LocalFileSystem(dir);
        PathTables.Create(fs, new NewTableMetadata("u", dir, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" }, 1), dir);
        foreach (var (name, rows) in (ReadOnlySpan<(string, long)>)[("a", 2), ("b", 3)])
        {
            using PathTable t = PathTables.Load(fs, dir)!;
            SnapshotProducer.Append(fs, t, dir, [File(dir, name, rows)]);
        }
        return fs;
    }

    private static string[] Live(LocalFileSystem fs)
    {
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        return [.. Kaminari.Seseragi.Lakehouse.Iceberg.Scan.TableScan.Plan(fs, m).Tasks.Select(t => Path.GetFileName(t.File.FilePath)).Order(StringComparer.Ordinal)];
    }

    private static SnapshotChange Removing(string dir, string name, long? baseSnapshot, Func<ContentFile, bool>? conflictsWith = null, IReadOnlyList<ContentFile>? added = null)
    {
        HashSet<string> paths = [$"{dir}/data/{name}"];
        return new SnapshotChange
        {
            Added = added ?? [], Removes = f => paths.Contains(f.FilePath), Required = paths, BaseSnapshotId = baseSnapshot, ConflictsWith = conflictsWith,
        };
    }

    [Fact]
    public void A_removed_file_is_deleted_in_its_manifest_and_a_manifest_left_with_none_is_dropped_later()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        {
            Snapshot s = SnapshotProducer.Commit(fs, t, dir.Path, Removing(dir.Path, "a", t.Metadata.CurrentSnapshotId));
            Assert.Equal(("delete", "1", "2", "3"), (s.Summary["operation"], s.Summary["deleted-data-files"], s.Summary["deleted-records"], s.Summary["total-records"]));
            Assert.Equal(("1", "1", "1"), (s.Summary["manifests-created"], s.Summary["manifests-kept"], s.Summary["manifests-replaced"]));
        }
        Assert.Equal(["b"], Live(fs));
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        IReadOnlyList<ManifestFile> list = ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!));
        // b's manifest kept (first: the newest), a's rewritten with its entry deleted (its sequence numbers kept).
        Assert.Equal([(1, 0, 0), (0, 0, 1)], list.Select(l => (l.AddedFiles ?? -1, l.ExistingFiles ?? -1, l.DeletedFiles ?? -1)));
        ContentFile deleted = Assert.Single(ManifestReader.ReadEntries(fs, list[1] with { Path = Relative(m, list[1].Path) }));
        Assert.Equal((EntryStatus.Deleted, 1L, 1L, m.CurrentSnapshotId), (deleted.Status, deleted.DataSequenceNumber, deleted.FileSequenceNumber, deleted.SnapshotId));
        Assert.Equal((3L, 3L), (list[1].SequenceNumber, list[1].MinSequenceNumber)); // no live entry: the snapshot's own

        // The next commit leaves a's manifest out: it lists no live file.
        using (PathTable t = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, t, dir.Path, [File(dir.Path, "c", 1)]);
        m = MetadataFiles.Load(fs).Metadata;
        Assert.Equal(2, ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!)).Count);
        Assert.Equal(["b", "c"], Live(fs));
    }

    [Fact]
    public void A_commit_whose_file_another_writer_removed_is_a_conflict()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        using (PathTable other = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Commit(fs, other, dir.Path, Removing(dir.Path, "a", other.Metadata.CurrentSnapshotId));

        Assert.Throws<IcebergCommitConflictException>(() =>
            SnapshotProducer.Commit(fs, stale, dir.Path, Removing(dir.Path, "a", stale.Metadata.CurrentSnapshotId, added: [File(dir.Path, "a2", 1)])));

        Assert.Equal(["b"], Live(fs));
        // Nothing of the lost commit stays: its manifests and lists are gone (a list and a manifest per snapshot).
        int snapshots = MetadataFiles.Load(fs).Metadata.Snapshots.Count;
        Assert.Equal(snapshots, Directory.GetFiles(Path.Combine(dir.Path, "metadata"), "snap-*.avro").Length);
        Assert.Equal(snapshots, Directory.GetFiles(Path.Combine(dir.Path, "metadata"), "*-m*.avro").Length);
    }

    [Fact]
    public void A_file_another_writer_added_conflicts_when_it_may_hold_the_rows_read_for()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        foreach (bool conflicts in (bool[])[true, false])
        {
            using PathTable stale = PathTables.Load(fs, dir.Path)!;
            string name = conflicts ? "x" : "y";
            using (PathTable other = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, other, dir.Path, [File(dir.Path, name, 1)]);
            SnapshotChange change = Removing(dir.Path, conflicts ? "a" : "b", stale.Metadata.CurrentSnapshotId, f => f.FilePath.EndsWith("/x", StringComparison.Ordinal));
            if (conflicts)
            {
                Assert.Throws<IcebergCommitConflictException>(() => SnapshotProducer.Commit(fs, stale, dir.Path, change));
                continue;
            }
            // A file that cannot hold them (and the earlier x, added before this change's base): committed on the table as it is.
            SnapshotProducer.Commit(fs, stale, dir.Path, change);
        }
        Assert.Equal(["a", "x", "y"], Live(fs));
    }

    [Fact]
    public void Whole_overwrites_take_the_files_another_writer_added_too()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        using (PathTable other = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, other, dir.Path, [File(dir.Path, "late", 4)]);

        Snapshot s = SnapshotProducer.Commit(fs, stale, dir.Path, new SnapshotChange { Operation = "overwrite", Added = [File(dir.Path, "new", 1)], Removes = static _ => true });

        Assert.Equal(["new"], Live(fs));
        Assert.Equal(("overwrite", "3", "9", "1"), (s.Summary["operation"], s.Summary["deleted-data-files"], s.Summary["deleted-records"], s.Summary["total-records"]));
    }

    [Fact]
    public void The_other_files_of_a_rewritten_manifest_stay_as_their_snapshot_added_them()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        var fs = new LocalFileSystem(dir.Path);
        PathTables.Create(fs, new NewTableMetadata("u", dir.Path, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1), dir.Path);
        long added;
        using (PathTable t = PathTables.Load(fs, dir.Path)!) added = SnapshotProducer.Append(fs, t, dir.Path, [File(dir.Path, "a", 1), File(dir.Path, "b", 2)])!.SnapshotId;
        using (PathTable t = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Commit(fs, t, dir.Path, Removing(dir.Path, "a", t.Metadata.CurrentSnapshotId));

        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        ManifestFile manifest = Assert.Single(ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!)));
        IReadOnlyList<ContentFile> entries = ManifestReader.ReadEntries(fs, manifest with { Path = Relative(m, manifest.Path) });
        Assert.Equal([(EntryStatus.Deleted, m.CurrentSnapshotId, 1L), (EntryStatus.Existing, (long?)added, 1L)],
            entries.Select(e => (e.Status, e.SnapshotId, e.DataSequenceNumber)));
        Assert.Equal((2L, 1L, 0, 1, 1), (manifest.SequenceNumber, manifest.MinSequenceNumber, manifest.AddedFiles ?? -1, manifest.ExistingFiles ?? -1, manifest.DeletedFiles ?? -1));
    }

    [Fact]
    public void Deletes_another_writer_added_conflict_with_a_change_that_rewrites_files()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        // Another writer deletes rows of b (a position delete file).
        using (PathTable other = PathTables.Load(fs, dir.Path)!)
            SnapshotProducer.Append(fs, other, dir.Path, [File(dir.Path, "b-deletes", 1) with { Content = FileContent.PositionDeletes }]);

        Assert.Throws<IcebergCommitConflictException>(() => SnapshotProducer.Commit(fs, stale, dir.Path, Removing(dir.Path, "b", stale.Metadata.CurrentSnapshotId)));
    }

    private static ContentFile Deletes(string location, string name, string dataFile) => File(location, name, 1) with
    {
        Content = FileContent.PositionDeletes, LowerBounds = [(PositionDeleteFiles.FilePathId, System.Text.Encoding.UTF8.GetBytes(dataFile))],
        UpperBounds = [(PositionDeleteFiles.FilePathId, System.Text.Encoding.UTF8.GetBytes(dataFile))],
    };

    [Theory]
    [InlineData("Delete", false)]
    [InlineData("Update", true)]
    [InlineData("Merge", true)]
    public void Delete_files_another_writer_added_conflict_with_an_update_or_a_merge_not_a_delete(string command, bool conflicts)
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        using (PathTable other = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, other, dir.Path, [Deletes(dir.Path, "b-other", $"{dir.Path}/data/b")]);

        var delta = new RowDelta
        {
            AddedDeletes = [Deletes(dir.Path, "b-ours", $"{dir.Path}/data/b")], ReferencedDataFiles = new HashSet<string> { $"{dir.Path}/data/b" },
            Command = Enum.Parse<RowLevelCommand>(command), BaseSnapshotId = stale.Metadata.CurrentSnapshotId,
        };
        using var target = new PathTarget(fs, stale, dir.Path);
        if (conflicts) Assert.Throws<IcebergCommitConflictException>(() => delta.Commit(target, fs, TableLocations.Of(stale.Metadata)));
        else delta.Commit(target, fs, TableLocations.Of(stale.Metadata));
    }

    [Theory]
    [InlineData("Delete", false)]
    [InlineData("Update", true)]
    public void A_delete_file_another_writer_removed_conflicts_with_an_update_that_replaces_it(string command, bool conflicts)
    {
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path);
        string old = $"{dir.Path}/data/b-old";
        using (PathTable t = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, t, dir.Path, [Deletes(dir.Path, "b-old", $"{dir.Path}/data/b")]);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        // Another writer removes the old delete file and adds none (as a compaction of delete files would): only the
        // file this change replaces being gone conflicts, no delete file was added.
        using (PathTable other = PathTables.Load(fs, dir.Path)!)
            new RowDelta { RemovedDeletes = new HashSet<string> { old }, BaseSnapshotId = other.Metadata.CurrentSnapshotId }
                .Commit(new PathTarget(fs, other, dir.Path), fs, TableLocations.Of(other.Metadata));

        var delta = new RowDelta
        {
            AddedDeletes = [Deletes(dir.Path, "b-ours", $"{dir.Path}/data/b")], RemovedDeletes = new HashSet<string> { old },
            ReferencedDataFiles = new HashSet<string> { $"{dir.Path}/data/b" }, Command = Enum.Parse<RowLevelCommand>(command), BaseSnapshotId = stale.Metadata.CurrentSnapshotId,
            Isolation = IsolationLevel.Snapshot,
        };
        using var target = new PathTarget(fs, stale, dir.Path);
        if (conflicts) Assert.Throws<IcebergCommitConflictException>(() => delta.Commit(target, fs, TableLocations.Of(stale.Metadata)));
        else delta.Commit(target, fs, TableLocations.Of(stale.Metadata));
    }

    [Fact]
    public async Task A_table_whose_number_properties_are_not_numbers_takes_the_change_that_fixes_them()
    {
        using var dir = new TempDirectory("iceberg-commit-");
        var fs = new LocalFileSystem(dir.Path);
        PathTables.Create(fs, new NewTableMetadata("u", dir.Path, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string> { ["commit.retry.num-retries"] = "four", ["write.metadata.previous-versions-max"] = "x" }, 1, FormatVersion: 2), dir.Path);
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            await AlterTable.RunAsync(target, [new TableEdit.UnsetProperties(["commit.retry.num-retries", "write.metadata.previous-versions-max"])], null, async: false, default);
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        Assert.False(m.Properties.ContainsKey("commit.retry.num-retries"));
        Assert.False(m.Properties.ContainsKey("write.metadata.previous-versions-max"));
    }

    [Fact]
    public async Task The_metadata_log_follows_the_properties_the_commit_sets()
    {
        // As Java's: a commit that sets previous-versions-max and delete-after-commit cuts the log and deletes what it drops at once.
        using var dir = new TempDirectory("iceberg-commit-");
        LocalFileSystem fs = Table(dir.Path); // created, then two appends
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            await AlterTable.RunAsync(target, [new TableEdit.UpgradeFormatVersion(2)], null, async: false, default);
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            await AlterTable.RunAsync(target, [new TableEdit.SetProperties(new Dictionary<string, string>
            {
                ["write.metadata.previous-versions-max"] = "1", ["write.metadata.delete-after-commit.enabled"] = "true",
            })], null, async: false, default);
        var loaded = MetadataFiles.Load(fs);
        // The log keeps the metadata file before; the older ones are deleted with this commit.
        string kept = Path.GetFileName(Assert.Single(loaded.Metadata.MetadataLog).MetadataFile);
        Assert.Equal([kept, Path.GetFileName(loaded.Path)], Directory.GetFiles(Path.Combine(dir.Path, "metadata"), "v*.metadata.json").Select(Path.GetFileName).Order());
    }

    private static string Relative(TableMetadata m, string path)
    {
        string root = m.Location.TrimEnd('/') + "/";
        return path.StartsWith(root, StringComparison.Ordinal) ? path[root.Length..] : path;
    }
}
