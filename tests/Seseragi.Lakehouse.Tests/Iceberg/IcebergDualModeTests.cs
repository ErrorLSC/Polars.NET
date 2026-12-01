using System.Buffers;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// The Iceberg kernel in both modes: metadata, manifests and scan planning read, and snapshots committed, blocking
/// over a file system that refuses asynchronous calls and asynchronously over one that refuses blocking calls, alike.
/// </summary>
public sealed class IcebergDualModeTests : IDisposable
{
    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);

    private readonly string _dir = Directory.CreateTempSubdirectory("iceberg-dual").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    /// <summary>A read-only file system as a writable one (writes refused), for the strict wrapper.</summary>
    private sealed class ReadOnly(IFileSystem inner) : IWritableFileSystem
    {
        public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
            inner.ListAsync(directory, startFrom, async, cancellationToken);

        public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
            inner.TryReadAllAsync(path, into, async, cancellationToken);

        public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken) =>
            inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);

        public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) => throw Refused();

        public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) => throw Refused();

        public FileWriteStream OpenWrite(string path, bool createOnly) => throw Refused();

        public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) => throw Refused();

        public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken) => throw Refused();

        private static NotSupportedException Refused() => new("The corpus is read only.");
    }

    private static string Describe(IReadOnlyList<ScanTask> tasks) => string.Join('\n', tasks
        .Select(t => $"{t.File.FilePath} [{string.Join(',', t.PositionDeletes.Select(d => d.FilePath))}] {t.DeletionVector?.FilePath} "
                     + $"[{string.Join(',', t.EqualityDeletes.Select(d => d.FilePath))}]")
        .Order(StringComparer.Ordinal));

    public static TheoryData<string> CorpusTables => [.. IcebergCorpus.TableNames];

    [Theory]
    [MemberData(nameof(CorpusTables))]
    public async Task A_table_plans_alike_in_both_modes(string table)
    {
        var blocking = new StrictFileSystem(new ReadOnly(IcebergCorpus.Storage(table)), asynchronous: false);
        var asynchronous = new StrictFileSystem(new ReadOnly(IcebergCorpus.Storage(table)), asynchronous: true);

        string? metadataFile = IcebergCorpus.MetadataFile(table); // tables whose metadata files a catalog named
        TableMetadata metadata = MetadataFiles.Load(blocking, metadataFile).Metadata;
        TableMetadata awaitedMetadata = (await MetadataFiles.LoadAsync(asynchronous, metadataFile, async: true, default)).Metadata;
        Assert.Equal(metadata.CurrentSnapshotId, awaitedMetadata.CurrentSnapshotId);

        TableScan scan = TableScan.Plan(blocking, metadata);
        TableScan awaitedScan = await TableScan.PlanAsync(asynchronous, awaitedMetadata, null, null, async: true, default);
        Assert.Equal(Describe(scan.Tasks), Describe(await awaitedScan.TasksAsync(async: true, default)));
        Assert.Equal(scan.FirstDataFile()?.FilePath, (await awaitedScan.FirstDataFileAsync(async: true, default))?.FilePath);
    }

    private static ContentFile File(string location, string name, long rows) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data, FilePath = $"{location}/data/{name}",
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = rows, FileSizeInBytes = 100 * rows,
    };

    /// <summary>Creates a table, appends to it twice and removes a file, in one mode; returns what each snapshot holds.</summary>
    private async Task<List<string>> WriteAsync(bool async)
    {
        string dir = Path.Combine(_dir, async ? "async" : "blocking");
        var fs = new StrictFileSystem(new LocalFileSystem(dir), async);
        var settings = new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" };
        await PathTables.CreateAsync(fs, new NewTableMetadata("u", dir, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []), settings, 1), dir,
            async, default);
        foreach (var (name, rows) in ((string, long)[])[("a", 2), ("b", 3)])
        {
            using PathTable t = (await PathTables.LoadAsync(fs, dir, async, default))!;
            Assert.NotNull(await SnapshotProducer.AppendAsync(fs, t, dir, [File(dir, name, rows)], null, async, default));
        }
        using (PathTable t = (await PathTables.LoadAsync(fs, dir, async, default))!)
        {
            HashSet<string> removed = [$"{dir}/data/a"];
            var change = new SnapshotChange { Added = [File(dir, "c", 4)], Removes = f => removed.Contains(f.FilePath), Required = removed };
            await SnapshotProducer.CommitAsync(fs, t, dir, change, null, async, default);
        }

        List<string> snapshots = [];
        TableMetadata m = (await MetadataFiles.LoadAsync(fs, null, async, default)).Metadata;
        for (Snapshot? s = m.CurrentSnapshot; s is not null; s = s.ParentSnapshotId is long p ? m.FindSnapshot(p) : null)
        {
            TableScan scan = await TableScan.PlanAsync(fs, m, new SnapshotSelector(s.SnapshotId, null, null), null, async, default);
            IReadOnlyList<ScanTask> tasks = await scan.TasksAsync(async, default);
            snapshots.Add($"{s.SequenceNumber} {s.Operation} {Describe(tasks).Replace(dir, "", StringComparison.Ordinal)}");
        }
        return snapshots;
    }

    [Fact]
    public async Task Commits_make_the_same_table_in_both_modes()
    {
        List<string> blocking = await WriteAsync(async: false);
        List<string> awaited = await WriteAsync(async: true);
        Assert.Equal(blocking, awaited);
        Assert.Equal(3, blocking.Count);
    }

    [Fact]
    public async Task A_commit_cancelled_before_it_is_offered_leaves_no_file()
    {
        string dir = Path.Combine(_dir, "cancelled");
        var fs = new StrictFileSystem(new LocalFileSystem(dir), asynchronous: true);
        await PathTables.CreateAsync(fs, new NewTableMetadata("u", dir, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string>(), 1), dir, async: true, default);
        string[] before = [.. Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal)];

        using PathTable t = (await PathTables.LoadAsync(fs, dir, async: true, default))!;
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await SnapshotProducer.AppendAsync(fs, t, dir, [File(dir, "a", 2)], null, async: true, cancelled.Token));
        Assert.Equal(before, Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal));
    }
}
