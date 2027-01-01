using System.Text;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Compaction in the kernel: which data files a rewrite takes and how it groups them (the rules of Java's
/// <c>BinPackRewriteFilePlanner</c>, 1.12, as Spark 4.1 + Iceberg 1.12 showed them), which delete files go with them,
/// what the commit keeps of the files' sequence numbers and which deletes other writers added conflict; and manifest
/// rewrites (entries kept as they were, other writers' commits meanwhile kept or planned anew).
/// </summary>
public sealed class IcebergRewriteTests
{
    private const long Target = 1_000_000;

    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);

    private static TableMetadata Table(int defaultSpec = 0) => new()
    {
        FormatVersion = 2, Location = "/t", LastUpdatedMs = 1, LastColumnId = 1, Schemas = [Schema], CurrentSchemaId = 0,
        Specs = [new PartitionSpec(0, []), new PartitionSpec(1, [])], DefaultSpecId = defaultSpec, Properties = new Dictionary<string, string>(),
    };

    private static ContentFile Data(string name, long size, long rows = 10, string partition = "x", int spec = 0, long sequence = 1) => new()
    {
        Status = EntryStatus.Existing, DataSequenceNumber = sequence, FileSequenceNumber = sequence, Content = FileContent.Data, FilePath = $"/t/data/{name}",
        FileFormat = "PARQUET", SpecId = spec, Partition = [partition], RecordCount = rows, FileSizeInBytes = size,
    };

    /// <summary>A position delete file of <paramref name="rows"/> rows: naming <paramref name="of"/> (file-scoped), or of the whole partition (null).</summary>
    private static ContentFile Positions(string name, long rows, string? of, string partition = "x", long sequence = 2, bool vector = false) => new()
    {
        Status = EntryStatus.Existing, DataSequenceNumber = sequence, FileSequenceNumber = sequence, Content = FileContent.PositionDeletes,
        FilePath = $"/t/data/{name}", FileFormat = vector ? "PUFFIN" : "PARQUET", SpecId = 0, Partition = [partition], RecordCount = rows, FileSizeInBytes = 10,
        ReferencedDataFile = vector ? $"/t/data/{of}" : null,
        LowerBounds = of is null || vector ? [] : [(PositionDeleteFiles.FilePathId, Encoding.UTF8.GetBytes($"/t/data/{of}"))],
        UpperBounds = of is null || vector ? [] : [(PositionDeleteFiles.FilePathId, Encoding.UTF8.GetBytes($"/t/data/{of}"))],
    };

    private static ContentFile Equalities(string name, long rows, string partition = "x", long sequence = 2) =>
        Positions(name, rows, null, partition, sequence) with { Content = FileContent.EqualityDeletes, EqualityIds = [1] };

    private static ScanTask Task(ContentFile file, params ContentFile[] deletes) => new(file,
        [.. deletes.Where(static d => d.Content == FileContent.PositionDeletes && d.FileFormat != "PUFFIN")],
        deletes.FirstOrDefault(static d => d.FileFormat == "PUFFIN"), [.. deletes.Where(static d => d.Content == FileContent.EqualityDeletes)]);

    private static string[][] Groups(IReadOnlyList<ScanTask> tasks, int defaultSpec = 0) =>
        [.. RewriteDataFiles.Plan(Table(defaultSpec), tasks, Target).Select(static g => g.Tasks.Select(static t => Path.GetFileName(t.File.FilePath)).ToArray())];

    [Fact]
    public void Small_files_are_rewritten_by_partition_when_five_or_more_or_more_than_the_target_size()
    {
        ScanTask[] tasks =
        [
            .. Enumerable.Range(0, 5).Select(i => Task(Data($"x{i}", 1000, partition: "x"))), // five small: rewritten
            .. Enumerable.Range(0, 4).Select(i => Task(Data($"y{i}", 1000, partition: "y"))), // four small: not
            Task(Data("z0", 600_000, partition: "z")), Task(Data("z1", 600_000, partition: "z")), // two, more than the target together
            Task(Data("w0", 1_900_000, partition: "w")), // one larger than 180%: split
            Task(Data("v0", 800_000, partition: "v")), Task(Data("v1", 1_700_000, partition: "v")), // within 75%–180%: not candidates
            Task(Data("u0", 700_000, partition: "u")), Task(Data("u1", 200_000, partition: "u")), // two, not more than the target
            Task(Data("x0", 1000, partition: "x")), // the same file in another task: counted once
        ];
        Assert.Equal([["x0", "x1", "x2", "x3", "x4"], ["z0", "z1"], ["w0"]], Groups(tasks));
    }

    [Fact]
    public void A_z_order_rewrite_takes_every_file_by_partition_whatever_its_size()
    {
        ScanTask[] tasks =
        [
            Task(Data("v0", 800_000, partition: "v")), Task(Data("v1", 1_700_000, partition: "v")), // of a good size: taken
            Task(Data("y0", 1000, partition: "y")), // one small file alone: taken
            Task(Data("o0", 1000, partition: "", spec: 1)), // an older spec's
            Task(Data("v0", 800_000, partition: "v")), // the same file in another task: counted once
        ];
        List<RewriteGroup> groups = RewriteDataFiles.Plan(Table(), tasks, Target, everyFile: true);
        Assert.Equal([["v0", "v1"], ["y0"], ["o0"]], groups.Select(static g => g.Tasks.Select(static t => Path.GetFileName(t.File.FilePath)).ToArray()));
        Assert.Empty(RewriteDataFiles.Plan(Table(), tasks[..2], Target));
    }

    [Fact]
    public void A_file_its_file_scoped_deletes_take_thirty_percent_of_is_rewritten_alone()
    {
        ScanTask[] tasks =
        [
            Task(Data("a", 800_000, rows: 10, partition: "a"), Positions("a-del", 3, "a", "a")), // 30%: rewritten, though of a good size
            Task(Data("b", 800_000, rows: 10, partition: "b"), Positions("b-del", 2, "b", "b")), // 20%
            Task(Data("c", 800_000, rows: 10, partition: "c"), Positions("c-del", 5, null, "c")), // a partition's deletes: not counted
            Task(Data("d", 800_000, rows: 10, partition: "d"), Equalities("d-del", 9, "d")), // equality deletes: not counted
            Task(Data("e", 800_000, rows: 10, partition: "e"), Positions("e-dv", 4, "e", "e", vector: true)), // a deletion vector: counted
            Task(Data("f", 800_000, rows: 10, partition: "f"), Positions("f-1", 2, "f", "f"), Positions("f-2", 2, "f", "f")), // summed: 40%
            Task(Data("g", 800_000, rows: 0, partition: "g"), Positions("g-del", 1, "g", "g")), // no rows: never
        ];
        Assert.Equal([["a"], ["e"], ["f"]], Groups(tasks));
    }

    [Fact]
    public void A_delete_file_that_names_one_file_by_its_bounds_counts_for_no_other_of_the_partition()
    {
        ContentFile a = Data("a", 800_000), b = Data("b", 800_000), aDel = Positions("a-del", 3, "a");
        ScanTask[] tasks = TableScan.Assign(Table(), [a, b], [aDel]);
        Assert.Equal([1, 0], tasks.Select(static t => t.PositionDeletes.Count));
        Assert.Equal([["a"]], Groups(tasks));
        Assert.Empty(Groups([Task(b, aDel)])); // whoever planned the task
    }

    [Fact]
    public void Files_of_older_specs_are_rewritten_together_into_the_current_one()
    {
        ScanTask[] tasks =
        [
            .. Enumerable.Range(0, 3).Select(i => Task(Data($"a{i}", 1000, partition: "a", spec: 0))),
            .. Enumerable.Range(0, 2).Select(i => Task(Data($"b{i}", 1000, partition: "b", spec: 0))),
            .. Enumerable.Range(0, 2).Select(i => Task(Data($"n{i}", 1000, partition: "a", spec: 1))),
        ];
        Assert.Equal([["a0", "a1", "a2", "b0", "b1"]], Groups(tasks, defaultSpec: 1));
    }

    [Theory]
    [InlineData(900_000, Target)] // under the target: one file
    [InlineData(2_100_000, 1_055_120)] // a remainder under 75% spread over two: 1.05 M each (+ 5 KiB)
    [InlineData(2_900_000, Target)] // a remainder over 75%: three files, of the target size
    [InlineData(5_000_000, Target)]
    public void The_new_files_close_at_the_input_over_the_files_expected(long input, long fileSize)
    {
        ScanTask[] tasks = [.. Enumerable.Range(0, 5).Select(i => Task(Data($"f{i}", input / 5)))];
        RewriteGroup group = Assert.Single(RewriteDataFiles.Plan(Table(), tasks, input / 5 * 2 > Target * 1.8 ? input : Target));
        if (input / 5 * 2 <= Target * 1.8) Assert.Equal(fileSize, group.FileSize);
    }

    [Fact]
    public void The_delete_files_that_name_a_rewritten_file_or_are_older_than_every_data_file_left_go()
    {
        ContentFile a = Data("a", 1000, sequence: 3), b = Data("b", 1000, sequence: 5), kept = Data("kept", 900_000, sequence: 4);
        ContentFile aDel = Positions("a-del", 1, "a", sequence: 6), keptDel = Positions("kept-del", 1, "kept", sequence: 6);
        ContentFile partitionDel = Positions("p-del", 2, null, sequence: 4), old = Positions("old", 1, null, sequence: 3), oldEq = Equalities("old-eq", 1, sequence: 3);
        var start = new Snapshot(9, 8, 7, 1, "/t/metadata/snap.avro", null, new Dictionary<string, string>(), 0, null, null);
        ScanTask[] all = [Task(a, aDel, partitionDel), Task(b, partitionDel), Task(kept, keptDel, partitionDel)];
        SnapshotChange change = RewriteDataFiles.Change(start, all, [new RewriteGroup([all[0], all[1]], 2000, Target)], []);

        Assert.Equal(("replace", 7L, 9L), (change.Operation, change.AddedDataSequenceNumber, change.BaseSnapshotId));
        Assert.True(change.Removes!(a) && change.Removes(b) && !change.Removes(kept));
        // The oldest data file left is kept's (4): what is older applies to nothing; a's own deletes go with it.
        bool[] removed = [.. ((ContentFile[])[aDel, keptDel, partitionDel, old, oldEq]).Select(change.RemovesDeletes!)];
        Assert.Equal([true, false, false, true, true], removed);
        // With nothing left but the new files, everything older than the snapshot read goes.
        SnapshotChange whole = RewriteDataFiles.Change(start, all, [new RewriteGroup(all, 2000, Target)], []);
        Assert.True(whole.RemovesDeletes!(partitionDel) && whole.RemovesDeletes(keptDel) && !whole.RemovesDeletes(Positions("same", 1, null, sequence: 7)));
    }

    [Fact]
    public void Only_position_deletes_that_may_delete_rows_of_a_rewritten_file_conflict()
    {
        ContentFile a = Data("a", 1000), b = Data("b", 1000, partition: "y");
        var start = new Snapshot(9, 8, 7, 1, "/t/metadata/snap.avro", null, new Dictionary<string, string>(), 0, null, null);
        Func<ContentFile, bool> conflicts = RewriteDataFiles.Change(start, [Task(a), Task(b)], [new RewriteGroup([Task(a)], 1000, Target)], []).ConflictsWithDeletes!;

        Assert.True(conflicts(Positions("named", 1, "a")));
        Assert.True(conflicts(Positions("dv", 1, "a", vector: true)));
        Assert.True(conflicts(Positions("partition", 1, null)));
        Assert.False(conflicts(Positions("other-file", 1, "a2")));
        Assert.False(conflicts(Positions("other-partition", 1, null, partition: "y")));
        Assert.False(conflicts(Equalities("eq", 1)));
        // Path bounds that do not hold the file's path.
        ContentFile between = Positions("between", 2, null) with
        {
            LowerBounds = [(PositionDeleteFiles.FilePathId, "/t/data/b"u8.ToArray())], UpperBounds = [(PositionDeleteFiles.FilePathId, "/t/data/c"u8.ToArray())],
        };
        Assert.False(conflicts(between));
        Assert.True(conflicts(between with { LowerBounds = [(PositionDeleteFiles.FilePathId, "/t/data/"u8.ToArray())] }));
    }

    // ------------------------------------------------------------------ commits on a table at a path

    private static ContentFile File(string dir, string name, long rows) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data, FilePath = $"{dir}/data/{name}",
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = rows, FileSizeInBytes = 100 * rows,
    };

    private static ContentFile Delete(string dir, string name, string of, FileContent content = FileContent.PositionDeletes) => File(dir, name, 1) with
    {
        Content = content, EqualityIds = content == FileContent.EqualityDeletes ? [1] : null,
        LowerBounds = content == FileContent.PositionDeletes ? [(PositionDeleteFiles.FilePathId, Encoding.UTF8.GetBytes($"{dir}/data/{of}"))] : [],
        UpperBounds = content == FileContent.PositionDeletes ? [(PositionDeleteFiles.FilePathId, Encoding.UTF8.GetBytes($"{dir}/data/{of}"))] : [],
    };

    /// <summary>An unpartitioned table at <paramref name="dir"/> with files a, b and c, each appended alone (sequence numbers 1, 2, 3).</summary>
    private static LocalFileSystem PathTable(string dir)
    {
        var fs = new LocalFileSystem(dir);
        PathTables.Create(fs, new NewTableMetadata("u", dir, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" }, 1), dir);
        foreach ((string name, long rows) in (ReadOnlySpan<(string, long)>)[("a", 2), ("b", 3), ("c", 4)])
        {
            using PathTable t = PathTables.Load(fs, dir)!;
            SnapshotProducer.Append(fs, t, dir, [File(dir, name, rows)]);
        }
        return fs;
    }

    private static IReadOnlyList<ScanTask> Tasks(LocalFileSystem fs) => TableScan.Plan(fs, MetadataFiles.Load(fs).Metadata).Tasks;

    /// <summary>The change that rewrites the files named of the table as <paramref name="t"/> holds it into <paramref name="into"/>.</summary>
    private static SnapshotChange Rewriting(LocalFileSystem fs, PathTable t, string dir, string into, params string[] names)
    {
        IReadOnlyList<ScanTask> all = TableScan.Plan(fs, t.Metadata).Tasks;
        ScanTask[] chosen = [.. all.Where(task => names.Contains(Path.GetFileName(task.File.FilePath)))];
        return RewriteDataFiles.Change(t.Metadata.CurrentSnapshot!, all, [new RewriteGroup(chosen, 0, Target)], [File(dir, into, 5)]);
    }

    private static string Relative(TableMetadata m, string path)
    {
        string root = m.Location.TrimEnd('/') + "/";
        return path.StartsWith(root, StringComparison.Ordinal) ? path[root.Length..] : path;
    }

    private static List<(ManifestFile Manifest, IReadOnlyList<ContentFile> Entries)> Manifests(LocalFileSystem fs)
    {
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        return [.. ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!))
            .Select(f => (f, ManifestReader.ReadEntries(fs, f with { Path = Relative(m, f.Path) })))];
    }

    [Fact]
    public void A_rewrite_keeps_the_sequence_number_of_the_snapshot_it_read()
    {
        using var dir = new TempDirectory("iceberg-rewrite-");
        LocalFileSystem fs = PathTable(dir.Path);
        Snapshot s;
        using (PathTable t = PathTables.Load(fs, dir.Path)!) s = SnapshotProducer.Commit(fs, t, dir.Path, Rewriting(fs, t, dir.Path, "ab", "a", "b"));

        Assert.Equal(("replace", "1", "2", "5", "5", "9"), (s.Summary["operation"], s.Summary["added-data-files"], s.Summary["deleted-data-files"],
            s.Summary["added-records"], s.Summary["deleted-records"], s.Summary["total-records"]));
        Assert.Equal(4L, s.SequenceNumber);
        var (manifest, entries) = Manifests(fs)[0];
        ContentFile added = Assert.Single(entries);
        // Its data sequence number the snapshot's read (3), its file sequence number the new snapshot's (4), as Spark's.
        Assert.Equal((EntryStatus.Added, 3L, 4L), (added.Status, added.DataSequenceNumber, added.FileSequenceNumber));
        Assert.Equal((4L, 3L), (manifest.SequenceNumber, manifest.MinSequenceNumber));
        Assert.Equal(["ab", "c"], Tasks(fs).Select(t => Path.GetFileName(t.File.FilePath)).Order(StringComparer.Ordinal));
    }

    [Theory]
    [InlineData("equality", false)] // still applies to the new file: its sequence number is the old one
    [InlineData("other-file", false)]
    [InlineData("rewritten-file", true)]
    [InlineData("removed", true)]
    public void A_rewrite_conflicts_with_position_deletes_of_its_files_and_their_removal_only(string meanwhile, bool conflicts)
    {
        using var dir = new TempDirectory("iceberg-rewrite-");
        LocalFileSystem fs = PathTable(dir.Path);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        SnapshotChange rewrite = Rewriting(fs, stale, dir.Path, "ab", "a", "b");
        using (PathTable other = PathTables.Load(fs, dir.Path)!)
        {
            SnapshotChange change = meanwhile switch
            {
                "equality" => new SnapshotChange { AddedDeletes = [Delete(dir.Path, "eq", "a", FileContent.EqualityDeletes)] },
                "other-file" => new SnapshotChange { AddedDeletes = [Delete(dir.Path, "c-del", "c")] },
                "rewritten-file" => new SnapshotChange { AddedDeletes = [Delete(dir.Path, "a-del", "a")] },
                _ => new SnapshotChange { Removes = f => f.FilePath.EndsWith("/b", StringComparison.Ordinal) },
            };
            SnapshotProducer.Commit(fs, other, dir.Path, change);
        }

        if (conflicts)
        {
            Assert.Throws<IcebergCommitConflictException>(() => SnapshotProducer.Commit(fs, stale, dir.Path, rewrite));
            return;
        }
        SnapshotProducer.Commit(fs, stale, dir.Path, rewrite);
        // The delete added meanwhile stays (an equality delete applies to the new file: sequence 3 < 4).
        IReadOnlyList<ScanTask> tasks = Tasks(fs);
        ScanTask ab = Assert.Single(tasks, t => t.File.FilePath.EndsWith("/ab", StringComparison.Ordinal));
        Assert.Equal(meanwhile == "equality" ? 1 : 0, ab.EqualityDeletes.Count);
    }

    // ------------------------------------------------------------------ manifests

    /// <summary>
    /// A table partitioned by id (identity) at <paramref name="dir"/>: files appended one by one, each in its own manifest,
    /// and two delete files (each in its own delete manifest).
    /// </summary>
    private static LocalFileSystem Partitioned(string dir, Dictionary<string, string>? properties = null)
    {
        var fs = new LocalFileSystem(dir);
        var spec = new PartitionSpec(0, [new PartitionField([1], 1000, "id", MetadataParser.ParseTransform("identity"))]);
        PathTables.Create(fs, new NewTableMetadata("p", dir, Schema, 1, spec, new SortOrder(0, []),
            new Dictionary<string, string>(properties ?? []) { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" }, 1000), dir);
        foreach ((string name, long id) in (ReadOnlySpan<(string, long)>)[("a", 2), ("b", 1), ("c", 2), ("d", 1)])
        {
            using PathTable t = PathTables.Load(fs, dir)!;
            SnapshotProducer.Append(fs, t, dir, [File(dir, name, 1) with { Partition = [id] }]);
        }
        foreach ((string name, string of, long id) in (ReadOnlySpan<(string, string, long)>)[("a-del", "a", 2), ("b-del", "b", 1)])
        {
            using PathTable t = PathTables.Load(fs, dir)!;
            SnapshotProducer.Commit(fs, t, dir, new SnapshotChange { AddedDeletes = [Delete(dir, name, of) with { Partition = [id] }] });
        }
        return fs;
    }

    /// <summary>The live entries of the current snapshot: name, status, the snapshot that added it, sequence numbers.</summary>
    private static string[] Entries(LocalFileSystem fs) =>
        [.. Manifests(fs).SelectMany(m => m.Entries.Where(static e => e.Status != EntryStatus.Deleted)
            .Select(e => $"{Path.GetFileName(e.FilePath)} {e.Content} {e.SnapshotId} {e.DataSequenceNumber}/{e.FileSequenceNumber}")).Order(StringComparer.Ordinal)];

    [Fact]
    public async Task Manifests_are_written_again_as_few_their_entries_kept_as_they_were()
    {
        using var dir = new TempDirectory("iceberg-manifests-");
        LocalFileSystem fs = Partitioned(dir.Path);
        string[] before = Entries(fs);
        Assert.Equal(6, Manifests(fs).Count);

        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
        {
            Snapshot s = (await RewriteManifests.RunAsync(target, fs, async: true, default))!;
            Assert.Equal(("replace", "2", "0", "6", "0"), (s.Summary["operation"], s.Summary["manifests-created"], s.Summary["manifests-kept"],
                s.Summary["manifests-replaced"], s.Summary["entries-processed"]));
            Assert.Equal(t.Metadata.CurrentSnapshot!.Summary["total-records"], s.Summary["total-records"]);
        }
        // One data and one delete manifest, every entry EXISTING with the snapshot that added it and its sequence numbers.
        var manifests = Manifests(fs);
        Assert.Equal([ManifestContent.Data, ManifestContent.Deletes], manifests.Select(static m => m.Manifest.Content));
        Assert.All(manifests.SelectMany(static m => m.Entries), static e => Assert.Equal(EntryStatus.Existing, e.Status));
        Assert.Equal(before.Select(static e => e.Replace(" Added ", " ")), Entries(fs).Select(static e => e.Replace(" Existing ", " ")));
        Assert.StartsWith("optimized-m-", Path.GetFileName(manifests[0].Manifest.Path));
        // Clustered by partition: id 1's files first (within a partition, as the manifests listed them).
        Assert.Equal(["b d", "a c"], manifests[0].Entries.Chunk(2).Select(static c => string.Join(" ", c.Select(static e => Path.GetFileName(e.FilePath)).Order(StringComparer.Ordinal))));
        Assert.Equal((0, 4, 0), (manifests[0].Manifest.AddedFiles ?? -1, manifests[0].Manifest.ExistingFiles ?? -1, manifests[0].Manifest.DeletedFiles ?? -1));

        // One manifest of each kind already: nothing to do, nothing committed.
        long current = MetadataFiles.Load(fs).Metadata.CurrentSnapshotId!.Value;
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            Assert.Null(await RewriteManifests.RunAsync(target, fs, async: false, default));
        Assert.Equal(current, MetadataFiles.Load(fs).Metadata.CurrentSnapshotId);
    }

    [Fact]
    public async Task Manifests_partitioned_by_a_column_dropped_since_are_written_again()
    {
        using var dir = new TempDirectory("iceberg-manifests-");
        var fs = new LocalFileSystem(dir.Path);
        IcebergSchema both = new(0, new IcebergStruct([.. Schema.Fields, new(2, "gone", false, IcebergPrimitive.Long)]), []);
        PathTables.Create(fs, new NewTableMetadata("u", dir.Path, both, 2, new PartitionSpec(0, [new PartitionField([2], 1000, "gone", new Transform(TransformKind.Void, 0, "void"))]),
            new SortOrder(0, []), new Dictionary<string, string>(), 1), dir.Path);
        foreach (string name in (string[])["a", "b"])
        {
            using PathTable t = PathTables.Load(fs, dir.Path)!;
            SnapshotProducer.Append(fs, t, dir.Path, [File(dir.Path, name, 1) with { Partition = [null] }]);
        }
        using PathTable table = PathTables.Load(fs, dir.Path)!;
        using var target = new PathTarget(fs, table, dir.Path);
        Assert.True(target.TryCommit(new TableChange([new TableUpdate.AddSchema(new IcebergSchema(1, Schema.Struct, []), 2), new TableUpdate.SetCurrentSchema(1)], [])));
        await target.RefreshAsync(async: true, default);

        await RewriteManifests.RunAsync(target, fs, async: true, default);
        Assert.Equal(["a b"], Manifests(fs).Select(static m => Names(m.Entries)));
    }

    [Fact]
    public async Task A_small_target_size_gives_a_manifest_per_partition_never_splitting_one()
    {
        using var dir = new TempDirectory("iceberg-manifests-");
        LocalFileSystem fs = Partitioned(dir.Path, new() { ["commit.manifest.target-size-bytes"] = "1" });
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            await RewriteManifests.RunAsync(target, fs, async: true, default);
        var manifests = Manifests(fs);
        Assert.Equal(["b d", "a c", "b-del", "a-del"], manifests.Select(static m => Names(m.Entries)));
    }

    /// <summary>The names of a manifest's files, in order of name.</summary>
    private static string Names(IEnumerable<ContentFile> entries) => string.Join(" ", entries.Select(static e => Path.GetFileName(e.FilePath)).Order(StringComparer.Ordinal));

    /// <summary>A path table as a target whose first commit another writer beats with <paramref name="meanwhile"/>.</summary>
    private sealed class Racing(LocalFileSystem fs, PathTable table, string dir, Action meanwhile) : ICommitTarget
    {
        private readonly PathTarget _inner = new(fs, table, dir);
        private bool _raced;

        public string Name => _inner.Name;

        public TableMetadata Metadata => _inner.Metadata;

        public int Commits { get; private set; }

        public ValueTask<bool> TryCommitAsync(TableChange change, bool async)
        {
            Commits++;
            if (!_raced)
            {
                _raced = true;
                meanwhile();
            }
            return _inner.TryCommitAsync(change, async);
        }

        public ValueTask RefreshAsync(bool async, CancellationToken cancellationToken) => _inner.RefreshAsync(async, cancellationToken);

        public void Dispose() => _inner.Dispose();
    }

    [Fact]
    public async Task A_manifest_rewrite_keeps_what_another_writer_appended_meanwhile()
    {
        using var dir = new TempDirectory("iceberg-manifests-");
        LocalFileSystem fs = Partitioned(dir.Path);
        using PathTable t = PathTables.Load(fs, dir.Path)!;
        using var target = new Racing(fs, t, dir.Path, () =>
        {
            using PathTable other = PathTables.Load(fs, dir.Path)!;
            SnapshotProducer.Append(fs, other, dir.Path, [File(dir.Path, "late", 1) with { Partition = [3L] }]);
        });
        await RewriteManifests.RunAsync(target, fs, async: true, default);

        Assert.Equal(2, target.Commits);
        var manifests = Manifests(fs);
        // The new manifests first, then the one appended meanwhile (kept as it is).
        Assert.Equal(["a b c d", "late", "a-del b-del"], manifests.Select(static m => Names(m.Entries)));
        Assert.Equal(5, Tasks(fs).Count);
    }

    [Fact]
    public async Task A_manifest_rewrite_whose_manifest_another_writer_replaced_is_planned_again()
    {
        using var dir = new TempDirectory("iceberg-manifests-");
        LocalFileSystem fs = Partitioned(dir.Path);
        using PathTable t = PathTables.Load(fs, dir.Path)!;
        // Meanwhile another writer removes c (its manifest written again).
        using var target = new Racing(fs, t, dir.Path, () =>
        {
            using PathTable other = PathTables.Load(fs, dir.Path)!;
            SnapshotProducer.Commit(fs, other, dir.Path, new SnapshotChange { Removes = static f => f.FilePath.EndsWith("/c", StringComparison.Ordinal) });
        });
        await RewriteManifests.RunAsync(target, fs, async: true, default);

        Assert.Equal(["a b d", "a-del b-del"], Manifests(fs).Select(static m => Names(m.Entries.Where(static e => e.Status != EntryStatus.Deleted))));
        // Nothing of the first plan stays: one list per snapshot, and only the manifests the table's snapshots list.
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        Assert.Equal(m.Snapshots.Count, Directory.GetFiles(Path.Combine(dir.Path, "metadata"), "snap-*.avro").Length);
        HashSet<string> listed = [.. m.Snapshots.SelectMany(s => ManifestReader.ReadList(fs, Relative(m, s.ManifestList!))).Select(static f => Path.GetFileName(f.Path))];
        Assert.Equal(listed.Order(StringComparer.Ordinal), Directory.GetFiles(Path.Combine(dir.Path, "metadata"), "*.avro")
            .Select(Path.GetFileName).Where(static f => !f!.StartsWith("snap-", StringComparison.Ordinal)).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task A_cancelled_manifest_rewrite_leaves_nothing_behind()
    {
        using var dir = new TempDirectory("iceberg-manifests-");
        LocalFileSystem fs = Partitioned(dir.Path);
        string[] before = [.. Directory.GetFiles(Path.Combine(dir.Path, "metadata")).Order(StringComparer.Ordinal)];
        using var cancel = new CancellationTokenSource();
        using PathTable t = PathTables.Load(fs, dir.Path)!;
        using var target = new Racing(fs, t, dir.Path, () => { });
        // Cancelled after the manifests and the list are written, before the commit is sent.
        var canceling = new CancelOnList(fs, cancel);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await RewriteManifests.RunAsync(target, canceling, async: true, cancel.Token));
        Assert.Equal(0, target.Commits);
        Assert.Equal(before, Directory.GetFiles(Path.Combine(dir.Path, "metadata")).Order(StringComparer.Ordinal));
    }

    /// <summary>A file system that cancels when a manifest list is written.</summary>
    private sealed class CancelOnList(IWritableFileSystem inner, CancellationTokenSource cancel) : ForwardingFileSystem(inner)
    {
        public override async ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            bool created = await base.TryCreateAsync(path, content, async, cancellationToken);
            if (Path.GetFileName(path).StartsWith("snap-", StringComparison.Ordinal)) await cancel.CancelAsync();
            return created;
        }

        public override async ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            await base.OverwriteAsync(path, content, async, cancellationToken);
            if (Path.GetFileName(path).StartsWith("snap-", StringComparison.Ordinal)) await cancel.CancelAsync();
        }

        public override FileWriteStream OpenWrite(string path, bool createOnly)
        {
            if (Path.GetFileName(path).StartsWith("snap-", StringComparison.Ordinal)) cancel.Cancel();
            return base.OpenWrite(path, createOnly);
        }
    }
}
