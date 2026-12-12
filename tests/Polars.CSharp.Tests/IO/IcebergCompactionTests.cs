using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>
/// Compaction and manifest rewrites of Iceberg tables at a path through the public API, blocking and asynchronously:
/// small files merged with their deletes applied, the rows unchanged, nothing committed when nothing is to do; a
/// predicate that cannot choose files refused; cancellation before the commit leaves nothing behind; another writer's
/// conflicting commit makes the rewrite run again. (Against Spark: the integration tests.)
/// </summary>
public class IcebergCompactionTests
{
    private sealed record Row(long id, string part);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    /// <summary>The live files of the current snapshot by content: data files per partition, and how many delete files.</summary>
    private static string Layout(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        string root = m.Location.TrimEnd('/') + "/";
        List<ContentFile> live = [.. ManifestReader.ReadList(fs, m.CurrentSnapshot!.ManifestList![root.Length..])
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = f.Path[root.Length..] })).Where(static e => e.Status != EntryStatus.Deleted)];
        return string.Join(" ", live.Where(static f => f.Content == FileContent.Data).GroupBy(static f => (string)f.Partition[0]!).OrderBy(static g => g.Key, StringComparer.Ordinal)
                   .Select(static g => $"{g.Key}:{g.Count()}"))
               + $" deletes:{live.Count(static f => f.Content != FileContent.Data)}";
    }

    /// <summary>How many data manifests the current snapshot lists.</summary>
    private static int Manifests(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        return ManifestReader.ReadList(fs, m.CurrentSnapshot!.ManifestList![(m.Location.TrimEnd('/').Length + 1)..]).Count(static f => f.Content == ManifestContent.Data);
    }

    private static string[] Files(string table) =>
        [.. Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(table, f)).Order(StringComparer.Ordinal)];

    /// <summary>A merge-on-read table partitioned by part: six files of a (two rows each, one row deleted by position), two of b.</summary>
    private static string Table(TempDirectory dir)
    {
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")], properties: new Dictionary<string, string>
        {
            ["write.delete.mode"] = "merge-on-read", ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2",
        });
        for (int i = 0; i < 6; i++)
        {
            using DataFrame rows = DataFrame.From<Row>([new(i, "a"), new(i + 100, "a")]);
            rows.WriteIceberg(table);
        }
        for (int i = 10; i < 12; i++)
        {
            using DataFrame rows = DataFrame.From<Row>([new(i, "b")]);
            rows.WriteIceberg(table);
        }
        Iceberg.Delete(table, Col("id") == 1);
        return table;
    }

    private static readonly long[] Rows = [0, 2, 3, 4, 5, 10, 11, 100, 101, 102, 103, 104, 105];

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Compaction_merges_small_files_with_their_deletes_and_keeps_the_rows(bool async)
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        Assert.Equal("a:6 b:2 deletes:1", Layout(table));
        Assert.Equal(Rows, Ids(table));

        if (async) await Iceberg.RewriteDataFilesAsync(table);
        else Iceberg.RewriteDataFiles(table);

        // a's six files into one (its delete file gone with the file it named), b's two left (fewer than five).
        Assert.Equal("a:1 b:2 deletes:0", Layout(table));
        Assert.Equal(Rows, Ids(table));
        IReadOnlyDictionary<string, string> summary = Metadata(table).CurrentSnapshot!.Summary;
        Assert.Equal(("replace", "1", "6", "11", "12", "1"), (summary["operation"], summary["added-data-files"], summary["deleted-data-files"],
            summary["added-records"], summary["deleted-records"], summary["removed-position-delete-files"]));

        Assert.True(Manifests(table) > 1);
        if (async) await Iceberg.RewriteManifestsAsync(table);
        else Iceberg.RewriteManifests(table);
        Assert.Equal(1, Manifests(table));
        Assert.Equal("replace", Metadata(table).CurrentSnapshot!.Summary["operation"]);
        Assert.Equal(Rows, Ids(table));

        // Nothing more to do: nothing committed.
        int versions = Directory.EnumerateFiles(Path.Combine(table, "metadata"), "*.metadata.json").Count();
        Iceberg.RewriteDataFiles(table);
        await Iceberg.RewriteManifestsAsync(table);
        Assert.Equal(versions, Directory.EnumerateFiles(Path.Combine(table, "metadata"), "*.metadata.json").Count());
    }

    [Fact]
    public void A_predicate_chooses_the_files_by_their_partitions_and_statistics()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        string before = Layout(table);
        Iceberg.RewriteDataFiles(table, where: Col("part") == "b");
        Iceberg.RewriteDataFiles(table, where: Col("id") > 1000);
        Assert.Equal(before, Layout(table));

        Iceberg.RewriteDataFiles(table, where: Col("id") >= 100 & Col("part") == "a");
        Assert.Equal("a:1 b:2 deletes:0", Layout(table));
        Assert.Equal(Rows, Ids(table));
    }

    [Fact]
    public void A_predicate_that_cannot_choose_files_is_refused()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        string[] before = Files(table);
        var e = Assert.Throws<IcebergException>(() => Iceberg.RewriteDataFiles(table, where: Col("id").Shift(1) == 1));
        Assert.Contains("cannot choose its data files by their partition values and metrics", e.Message);
        Assert.Equal(before, Files(table));
    }

    [Fact]
    public async Task A_cancelled_compaction_changes_nothing()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        string[] before = Files(table);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Iceberg.RewriteDataFilesAsync(table, cancellationToken: cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Iceberg.RewriteManifestsAsync(table, cancellationToken: cancelled.Token));
        Assert.Equal(before, Files(table));
    }

    /// <summary>A path table as a target whose first commit another writer beats with <paramref name="meanwhile"/>.</summary>
    private sealed class Racing(IcebergTableFiles t, PathTable table, Action meanwhile) : ICommitTarget
    {
        private readonly PathTarget _inner = new(t.Store, table, t.Root);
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

    private static async Task<Snapshot> RacedAsync(string table, Action meanwhile, CancellationToken cancellationToken = default)
    {
        using IcebergTableFiles t = Kaminari.Sazanami.Concurrency.DualMode.Sync(IcebergKernelWrite.OpenAsync(table, null, async: false, default));
        using PathTable loaded = PathTables.Load(t.Store, t.Root)!;
        using var target = new Racing(t, loaded, meanwhile);
        return await IcebergMaintenance.RewriteDataFilesAsync(t, target, null, null, async: true, cancellationToken);
    }

    [Fact]
    public async Task A_compaction_another_writer_deleted_rows_of_meanwhile_is_made_again()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        // Meanwhile a row of a file being rewritten is deleted by position: the rewrite would bring it back; it runs again.
        Snapshot s = (await RacedAsync(table, () => Iceberg.Delete(table, Col("id") == 3)))!;

        Assert.Equal("replace", s.Summary["operation"]);
        Assert.Equal([0L, 2, 4, 5, 10, 11, 100, 101, 102, 103, 104, 105], Ids(table));
        Assert.Equal("a:1 b:2 deletes:0", Layout(table));
        // The files the first run wrote are gone.
        Assert.Empty(await IcebergMaintenance.OrphansOfAgeAsync(table, TimeSpan.Zero, null, remove: false, async: true, default));
    }

    [Fact]
    public async Task A_compaction_keeps_what_another_writer_appended_meanwhile()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        await RacedAsync(table, () =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(7, "a")]);
            rows.WriteIceberg(table);
        });
        Assert.Equal("a:2 b:2 deletes:0", Layout(table));
        Assert.Equal([.. Rows.Append(7L).Order()], Ids(table));
        Assert.Empty(await IcebergMaintenance.OrphansOfAgeAsync(table, TimeSpan.Zero, null, remove: false, async: true, default));
    }

    /// <summary>A table's storage that counts the reads of each of its manifests (not manifest lists), by file name (the
    /// scan reads them by their locations, the commit by paths in the table).</summary>
    private sealed class ManifestReads(IWritableFileSystem inner) : IWritableFileSystem
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _reads = new(StringComparer.Ordinal);

        public IReadOnlyDictionary<string, int> Reads => _reads;

        private void Seen(string path)
        {
            string name = Path.GetFileName(path);
            if (name.EndsWith(".avro", StringComparison.Ordinal) && !name.StartsWith("snap-", StringComparison.Ordinal)) _reads.AddOrUpdate(name, 1, static (_, n) => n + 1);
        }

        public ValueTask<bool> TryReadAllAsync(string path, System.Buffers.IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
        {
            Seen(path);
            return inner.TryReadAllAsync(path, into, async, cancellationToken);
        }

        public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string version, bool async,
            CancellationToken cancellationToken)
        {
            Seen(path);
            return inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
        }

        public Kaminari.Seseragi.Files.IO.FileWriteStream OpenWrite(string path, bool createOnly) => inner.OpenWrite(path, createOnly);

        public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
            inner.TryCreateAsync(path, content, async, cancellationToken);

        public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
            inner.OverwriteAsync(path, content, async, cancellationToken);

        public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string startFrom, bool async, CancellationToken cancellationToken) =>
            inner.ListAsync(directory, startFrom, async, cancellationToken);

        public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) => inner.DeleteAsync(path, async, cancellationToken);

        public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken) =>
            inner.ListAllAsync(directory, async, cancellationToken);

        public IReadOnlyList<string> ListDirectories(string directory) => inner.ListDirectories(directory);

        public bool DeleteDirectoryIfEmpty(string directory) => inner.DeleteDirectoryIfEmpty(directory);

        public void CreateDirectory(string directory) => inner.CreateDirectory(directory);
    }

    [Fact]
    public async Task A_compaction_reads_each_manifest_once_whatever_its_number_of_groups()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")]);
        // Six appends of a row in each of twelve partitions: six manifests, twelve groups.
        for (int i = 0; i < 6; i++)
        {
            using DataFrame rows = DataFrame.From<Row>([.. Enumerable.Range(0, 12).Select(p => new Row(i * 12 + p, $"p{p:D2}"))]);
            rows.WriteIceberg(table);
        }
        (IWritableFileSystem store, string root) = TableStorage.Open(table, CloudArgs.Local);
        var counted = new ManifestReads(store);
        using (var t = new IcebergTableFiles(counted, root, CloudArgs.Local, table))
        using (PathTable loaded = PathTables.Load(counted, root)!)
        using (var target = new PathTarget(counted, loaded, root))
            await IcebergMaintenance.RewriteDataFilesAsync(t, target, null, null, async: true, default);

        Assert.Equal("p00:1 p01:1 p02:1 p03:1 p04:1 p05:1 p06:1 p07:1 p08:1 p09:1 p10:1 p11:1 deletes:0", Layout(table));
        // The groups' scans share the plan: each manifest is read for it once (and once more by the commit, which
        // rewrites those that list a file rewritten), not once per group.
        Assert.Equal(6, counted.Reads.Count);
        Assert.All(counted.Reads, read => Assert.True(read.Value <= 2, $"{read.Key} read {read.Value} times"));
    }

    [Fact]
    public async Task A_compaction_cancelled_after_writing_its_files_removes_them()
    {
        using var dir = new TempDirectory("iceberg-compaction-");
        string table = Table(dir);
        using var cancel = new CancellationTokenSource();
        // The commit loses to an append; the cancellation comes while it waits to try again.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => RacedAsync(table, () =>
        {
            using (DataFrame rows = DataFrame.From<Row>([new(7, "a")])) rows.WriteIceberg(table);
            cancel.Cancel();
        }, cancel.Token));
        Assert.Equal("a:7 b:2 deletes:1", Layout(table));
        Assert.Empty(await IcebergMaintenance.OrphansOfAgeAsync(table, TimeSpan.Zero, null, remove: false, async: true, default));
    }
}
