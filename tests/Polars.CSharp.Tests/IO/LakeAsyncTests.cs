using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.NET.Core;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Wrappers;
using System.Buffers;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;
using Polars.TestSupport;

namespace Polars.CSharp.Tests;

/// <summary>
/// The table operations of the Delta and Iceberg kernels run asynchronously (the engine's part on a thread of its own,
/// the reads and commits awaited): they leave the tables as the blocking ones do, and one cancelled while the engine
/// writes its files leaves the table as it was and no file behind.
/// </summary>
[RunsLong]
public class LakeAsyncTests
{
    private sealed record Row(long id, string part, double x);

    private static readonly Row[] First = [new(1, "a", 1.5), new(2, "a", 2.5), new(3, "b", -1), new(4, "c", 0)];
    private static readonly Row[] Source = [new(2, "a", 20), new(3, "b", 30), new(7, "d", 70)];

    private static string[] Rows(DataFrame read)
    {
        using DataFrame sorted = read.Sort(Col("id"));
        long[] ids = sorted["id"].ToArray<long>();
        string[] parts = sorted["part"].ToArray<string>();
        double[] xs = sorted["x"].ToArray<double>();
        return [.. ids.Select((id, i) => $"{id}:{parts[i]}:{xs[i].ToString(CultureInfo.InvariantCulture)}")];
    }

    private static string[] IcebergRows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        return Rows(read);
    }

    private static string[] DeltaRows(string table)
    {
        using DataFrame read = DataFrame.ReadDelta(table);
        return Rows(read);
    }

    /// <summary>Every file under the table's directory but its log or metadata, by its path in it.</summary>
    private static string[] Files(string table, string skipped) =>
    [
        .. Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(table, f))
            .Where(f => !f.StartsWith(skipped, StringComparison.Ordinal))
            .Order(StringComparer.Ordinal),
    ];

    private static string[] MetadataNames(string table) =>
        [.. Directory.EnumerateFiles(Path.Combine(table, "metadata")).Select(Path.GetFileName).Order(StringComparer.Ordinal)!];

    private static string[] LogFiles(string table) =>
        [.. Directory.EnumerateFiles(Path.Combine(table, "_delta_log")).Select(Path.GetFileName).Order(StringComparer.Ordinal)!];

    private static LazyFrameHandle Lazy(Row[] rows)
    {
        using DataFrame df = DataFrame.From(rows);
        using LazyFrame lazy = df.Lazy();
        return lazy.CloneHandle();
    }

    /// <summary>
    /// Rows enough for the engine to stream them in several batches, and the files written to close (with
    /// <see cref="SmallFiles"/>) before a cancellation is seen: ids from 100, parts a, b and d.
    /// </summary>
    private static Row[] Many(int count) => [.. Enumerable.Range(0, count).Select(static i => new Row(100 + i, "abd"[i % 3].ToString(), i))];

    /// <summary>The rows, through a column that cancels <paramref name="cancel"/> as the engine computes it (<see cref="CancellingX"/>).</summary>
    private static LazyFrameHandle Cancelling(Row[] rows, CancellationTokenSource cancel, int afterRows)
    {
        using DataFrame df = DataFrame.From(rows);
        using LazyFrame lazy = df.Lazy();
        using LazyFrame mapped = lazy.WithColumns(CancellingX(cancel, afterRows).Alias("x"));
        return mapped.CloneHandle();
    }

    /// <summary>
    /// The column x, cancelling <paramref name="cancel"/> once the engine has computed it for
    /// <paramref name="afterRows"/> rows (streamed into files: those of the batches before written, some closed).
    /// </summary>
    private static Expr CancellingX(CancellationTokenSource cancel, int afterRows)
    {
        long seen = 0;
        return Col("x").MapBatches((Series s) =>
        {
            if (Interlocked.Add(ref seen, s.Length) >= afterRows) cancel.Cancel();
            return s;
        }, DataType.Float64);
    }

    /// <summary>Rows of the tables the cancellations are made on: those of a change, written again, fill several files.</summary>
    private const int CancelRows = 600_000;

    /// <summary>Files closed at 64 KiB: a change's files land before it is cancelled.</summary>
    private const string SmallFiles = "65536";

    private static ExprHandle Handle(Expr e)
    {
        using (e) return e.CloneHandle();
    }

    private static readonly Dictionary<string, string> MergeOnRead = new()
    {
        ["write.delete.mode"] = "merge-on-read", ["write.update.mode"] = "merge-on-read", ["write.merge.mode"] = "merge-on-read",
    };

    private static string IcebergTable(TempDirectory dir, string name, bool mergeOnRead, int more = 0)
    {
        string table = Path.Combine(dir.Path, name);
        Dictionary<string, string> properties = mergeOnRead ? new(MergeOnRead) : [];
        if (more > 0) properties["write.target-file-size-bytes"] = SmallFiles;
        IcebergKernelWrite.Write(Lazy([.. First, .. Many(more)]), table, IcebergKernelWriteMode.Append, null, ["part"], ["identity"], ["part"],
            properties, false, null);
        return table;
    }

    /// <summary>A write, an overwrite by a predicate, a delete, an update and a merge, in either mode.</summary>
    private static async Task IcebergChanges(string table, bool async)
    {
        await IcebergKernelWrite.WriteAsync(Lazy([new(5, "a", 5), new(6, "d", 6)]), table, IcebergKernelWriteMode.Append, null, null, null, null, null, false, null,
            async, default);
        await IcebergKernelWrite.WriteAsync(Lazy([new(4, "c", 40)]), table, IcebergKernelWriteMode.Overwrite, Handle(Col("part") == "c"), null, null, null,
            null, false, null, async, default);
        await IcebergKernelWrite.DeleteAsync(table, Handle(Col("id") == 1L), null, async, default);
        await IcebergKernelWrite.UpdateAsync(table, Handle(Col("part") == "a"), ["x"], [Handle(Col("x") * 2.0)], null, async, default);
        await IcebergKernelWrite.MergeAsync(table, Lazy(Source), ["id"], [], false, null, async, default);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Iceberg_changes_made_asynchronously_leave_the_table_as_blocking_ones(bool mergeOnRead)
    {
        using var dir = new TempDirectory("iceberg-async-");
        string blocking = IcebergTable(dir, "blocking", mergeOnRead), asynchronous = IcebergTable(dir, "async", mergeOnRead);
        await IcebergChanges(blocking, async: false);
        await IcebergChanges(asynchronous, async: true);

        Assert.Equal(["2:a:20", "3:b:30", "4:c:40", "5:a:10", "6:d:6", "7:d:70"], IcebergRows(blocking));
        Assert.Equal(IcebergRows(blocking), IcebergRows(asynchronous));
        static string[] Operations(string table) => [.. MetadataFiles.Load(new LocalFileSystem(table)).Metadata.Snapshots
            .Select(s => s.Summary["operation"])];
        Assert.Equal(Operations(blocking), Operations(asynchronous));
    }

    /// <summary>A table made at a path (created by a write, or empty), its rows read back by the managed scan.</summary>
    private static async Task<(string[] Rows, IcebergDetailInfo Detail, long Snapshots, IcebergDetailInfo Empty)> MadeAndRead(string dir, bool async)
    {
        string table = Path.Combine(dir, "t"), empty = Path.Combine(dir, "empty");
        await IcebergKernelWrite.WriteAsync(Lazy(First), table, IcebergKernelWriteMode.Append, null, ["part"], ["identity"], ["part"], null, false, null, async, default);
        await IcebergKernelWrite.WriteAsync(Lazy(Source), table, IcebergKernelWriteMode.Append, null, null, null, null, null, false, null, async, default);
        using (LazyFrame lazy = DataFrame.From(First).Lazy())
        using (SchemaHandle schema = PolarsWrapper.GetLazySchema(lazy.CloneHandle()))
            await IcebergKernelWrite.CreateTableAsync(empty, schema, ["part"], ["identity"], ["part"], null, null, null, async, default);

        using var scanned = new LazyFrame(await IcebergKernelScan.ScanAsync(table, null, null, null, null, null, async, default));
        using DataFrame rows = scanned.Collect();
        IcebergDetailInfo detail = await IcebergKernelDetail.DetailAsync(table, null, async, default);
        using var snapshots = new DataFrame(await IcebergKernelDetail.SnapshotsAsync(table, null, async, default));
        return ([.. Rows(rows).Order(StringComparer.Ordinal)], detail, snapshots.Height, await IcebergKernelDetail.DetailAsync(empty, null, async, default));
    }

    [Fact]
    public async Task An_Iceberg_table_made_and_read_asynchronously_is_the_one_made_blocking()
    {
        using var dir = new TempDirectory("iceberg-async-make-");
        string blockingDir = Directory.CreateDirectory(Path.Combine(dir.Path, "blocking")).FullName;
        string asyncDir = Directory.CreateDirectory(Path.Combine(dir.Path, "async")).FullName;
        var blocking = await MadeAndRead(blockingDir, async: false);
        var asynchronous = await MadeAndRead(asyncDir, async: true);

        Assert.Equal(["1:a:1.5", "2:a:2.5", "2:a:20", "3:b:-1", "3:b:30", "4:c:0", "7:d:70"], blocking.Rows);
        Assert.Equal(blocking.Rows, asynchronous.Rows);
        Assert.Equal(2, asynchronous.Snapshots);
        Assert.Equal(blocking.Snapshots, asynchronous.Snapshots);
        foreach ((IcebergDetailInfo b, IcebergDetailInfo a) in (ReadOnlySpan<(IcebergDetailInfo, IcebergDetailInfo)>)[(blocking.Detail, asynchronous.Detail), (blocking.Empty, asynchronous.Empty)])
        {
            Assert.Equal((b.FormatVersion, b.SnapshotCount, b.NumFiles, b.NumRecords), (a.FormatVersion, a.SnapshotCount, a.NumFiles, a.NumRecords));
            Assert.Equal(b.PartitionBy, a.PartitionBy);
        }
        Assert.Equal(7, asynchronous.Detail.NumRecords);
        Assert.Equal(0, asynchronous.Empty.SnapshotCount);
    }

    [Fact]
    public async Task A_write_creating_an_Iceberg_table_cancelled_while_the_engine_writes_leaves_no_table()
    {
        using var dir = new TempDirectory("iceberg-async-cancel-");
        string table = Path.Combine(dir.Path, "t");
        using var cancel = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => IcebergKernelWrite.WriteAsync(Cancelling(Many(CancelRows), cancel, CancelRows * 3 / 4),
            table, IcebergKernelWriteMode.Append, null, ["part"], ["identity"], ["part"], new Dictionary<string, string> { ["write.target-file-size-bytes"] = SmallFiles },
            false, null, async: true, cancel.Token).AsTask());

        // The table is made by the commit of its rows (as Spark's CREATE TABLE AS SELECT): no table, no file.
        Assert.False(Directory.Exists(Path.Combine(table, "metadata")));
        Assert.True(!Directory.Exists(table) || Files(table, "metadata").Length == 0);
        Assert.Throws<IcebergTableNotFoundException>(() => IcebergRows(table));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_of_no_rows_creating_an_Iceberg_table_makes_it_empty(bool async)
    {
        using var dir = new TempDirectory("iceberg-async-empty-");
        string table = Path.Combine(dir.Path, "t");
        await IcebergKernelWrite.WriteAsync(Lazy([]), table, IcebergKernelWriteMode.Append, null, ["part"], ["identity"], ["part"], null, false, null, async, default);
        Assert.Equal(["v1.metadata.json", "version-hint.text"], MetadataNames(table));
        Assert.Equal([], IcebergRows(table));
        Assert.Equal(0, IcebergKernelDetail.Detail(table).SnapshotCount);
    }

    /// <summary>Iceberg operations cancelled as the engine writes their files: their rows go through <see cref="Cancelling"/>.</summary>
    public static TheoryData<string, bool> IcebergCancelled => new()
    {
        { "append", false }, { "overwrite", false }, { "update", false }, { "update", true }, { "merge", false }, { "merge", true },
    };

    [Theory]
    [MemberData(nameof(IcebergCancelled))]
    public async Task An_Iceberg_change_cancelled_while_the_engine_writes_leaves_the_table_and_no_file(string operation, bool mergeOnRead)
    {
        using var dir = new TempDirectory("iceberg-async-cancel-");
        string table = IcebergTable(dir, "t", mergeOnRead, more: CancelRows);
        string[] rows = IcebergRows(table), metadata = MetadataNames(table), files = Files(table, "metadata");
        using var cancel = new CancellationTokenSource();
        Task change = operation switch
        {
            "append" => IcebergKernelWrite.WriteAsync(Cancelling(Many(CancelRows), cancel, CancelRows * 3 / 4), table, IcebergKernelWriteMode.Append, null, null, null, null,
                null, false, null, async: true, cancel.Token).AsTask(),
            "overwrite" => IcebergKernelWrite.WriteAsync(Cancelling(Many(CancelRows), cancel, CancelRows * 3 / 4), table, IcebergKernelWriteMode.Overwrite, null, null, null,
                null, null, false, null, async: true, cancel.Token).AsTask(),
            "update" => IcebergKernelWrite.UpdateAsync(table, Handle(Col("part") == "a"), ["x"],
                [Handle(CancellingX(cancel, CancelRows / 4))], null, async: true, cancel.Token).AsTask(),
            // The source is collected first: cancelled then, before the merge's engine part begins.
            _ => IcebergKernelWrite.MergeAsync(table, Cancelling([new(2, "a", 9), new(9, "e", 9)], cancel, 1), ["id"], [], false, null, async: true,
                cancel.Token).AsTask(),
        };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => change);

        Assert.True(cancel.IsCancellationRequested);
        Assert.Equal(rows, IcebergRows(table));
        Assert.Equal(metadata, MetadataNames(table));
        Assert.Equal(files, Files(table, "metadata"));
    }

    /// <summary>A table's storage that cancels <paramref name="cancel"/> as the first file of its metadata directory is written.</summary>
    private sealed class CancelAtMetadata(IWritableFileSystem inner, CancellationTokenSource cancel) : IWritableFileSystem
    {
        private void Seen(string path)
        {
            if (path.Replace('\\', '/').Contains("metadata/", StringComparison.Ordinal)) cancel.Cancel();
        }

        public FileWriteStream OpenWrite(string path, bool createOnly)
        {
            Seen(path);
            return inner.OpenWrite(path, createOnly);
        }

        public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            Seen(path);
            return inner.TryCreateAsync(path, content, async, cancellationToken);
        }

        public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            Seen(path);
            return inner.OverwriteAsync(path, content, async, cancellationToken);
        }

        public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string startFrom, bool async, CancellationToken cancellationToken) =>
            inner.ListAsync(directory, startFrom, async, cancellationToken);

        public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
            inner.TryReadAllAsync(path, into, async, cancellationToken);

        public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string version, bool async,
            CancellationToken cancellationToken) =>
            inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);

        public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) => inner.DeleteAsync(path, async, cancellationToken);

        public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken) =>
            inner.ListAllAsync(directory, async, cancellationToken);

        public IReadOnlyList<string> ListDirectories(string directory) => inner.ListDirectories(directory);

        public bool DeleteDirectoryIfEmpty(string directory) => inner.DeleteDirectoryIfEmpty(directory);

        public void CreateDirectory(string directory) => inner.CreateDirectory(directory);
    }

    [Theory]
    [InlineData("append", false)]
    [InlineData("delete", false)]
    [InlineData("delete", true)]
    [InlineData("update", false)]
    [InlineData("update", true)]
    [InlineData("merge", false)]
    [InlineData("merge", true)]
    public async Task An_Iceberg_change_cancelled_once_its_files_are_written_commits_nothing_and_leaves_no_file(string operation, bool mergeOnRead)
    {
        using var dir = new TempDirectory("iceberg-async-cancel-");
        string table = IcebergTable(dir, "t", mergeOnRead);
        string[] rows = IcebergRows(table), metadata = MetadataNames(table), files = Files(table, "metadata");
        using var cancel = new CancellationTokenSource();
        (IWritableFileSystem store, string root) = TableStorage.Open(table, CloudArgs.Local);
        var watched = new CancelAtMetadata(store, cancel);
        using var t = new IcebergTableFiles(watched, root, CloudArgs.Local, table);
        using PathTable loaded = PathTables.Load(watched, root)!;
        using var target = new PathTarget(watched, loaded, root);
        using DataFrame source = DataFrame.From(Source);
        using ExprHandle predicate = Handle(Col("id") == 1L), part = Handle(Col("part") == "a");
        IReadOnlyList<MergeClause> upsert = IcebergKernelWrite.Upsert();
        List<MergeAssignment> set = [new("x", Handle(Col("x") * 2.0))];
        try
        {
            // Each writes data files (or delete files) first: the commit's manifests then cancel it.
            Task change = operation switch
            {
                "append" => IcebergKernelWrite.CommitAsync(t, target, Lazy(Source), IcebergKernelWriteMode.Append, null, false, async: true, cancel.Token).AsTask(),
                "delete" => IcebergRowLevel.DeleteAsync(t, target, predicate, async: true, cancel.Token).AsTask(),
                "update" => IcebergUpdate.UpdateAsync(t, target, part, set, async: true, cancel.Token).AsTask(),
                _ => IcebergMerge.MergeAsync(t, target, source.Handle, ["id"], upsert, false, async: true, cancel.Token).AsTask(),
            };
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => change);
        }
        finally
        {
            foreach (MergeClause clause in upsert) clause.Dispose();
            foreach (MergeAssignment a in set) a.Value.Dispose();
        }

        Assert.True(cancel.IsCancellationRequested);
        Assert.Equal(rows, IcebergRows(table));
        Assert.Equal(metadata, MetadataNames(table));
        Assert.Equal(files, Files(table, "metadata"));
    }

    [Fact]
    public async Task An_Iceberg_change_cancelled_before_it_begins_changes_nothing()
    {
        using var dir = new TempDirectory("iceberg-async-cancel-");
        string table = IcebergTable(dir, "t", mergeOnRead: false);
        string[] metadata = MetadataNames(table), files = Files(table, "metadata");
        using var cancel = new CancellationTokenSource();
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            IcebergKernelWrite.WriteAsync(Lazy(Source), table, IcebergKernelWriteMode.Append, null, null, null, null, null, false, null, async: true, cancel.Token)
                .AsTask());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            IcebergKernelWrite.DeleteAsync(table, Handle(Col("id") == 1L), null, async: true, cancel.Token).AsTask());
        Assert.Equal(metadata, MetadataNames(table));
        Assert.Equal(files, Files(table, "metadata"));
    }

    private static string DeltaTable(TempDirectory dir, string name, int more = 0)
    {
        string table = Path.Combine(dir.Path, name);
        DeltaKernelWrite.Write(table, Lazy([.. First, .. Many(more)]), KernelWriteMode.Append, ["part"],
            configuration: more > 0 ? new Dictionary<string, string> { ["delta.targetFileSize"] = SmallFiles } : null);
        return table;
    }

    /// <summary>A write, a delete, an update and a merge, in either mode.</summary>
    private static async Task DeltaChanges(string table, bool async)
    {
        await DeltaKernelWrite.WriteAsync(table, Lazy([new(5, "a", 5), new(6, "d", 6)]), KernelWriteMode.Append, null, null, null, false, null, null, null,
            async, default);
        await DeltaKernelDelete.DeleteAsync(table, Handle(Col("id") == 1L), null, async, default);
        await DeltaKernelUpdate.UpdateAsync(table, Handle(Col("part") == "a"), [("x", Handle(Col("x") * 2.0))], null, async, default);
        await DeltaKernelMerge.MergeAsync(table, Lazy(Source), ["id"], [], false, null, async, default);
    }

    [Fact]
    public async Task Delta_changes_made_asynchronously_leave_the_table_as_blocking_ones()
    {
        using var dir = new TempDirectory("delta-async-");
        string blocking = DeltaTable(dir, "blocking"), asynchronous = DeltaTable(dir, "async");
        await DeltaChanges(blocking, async: false);
        await DeltaChanges(asynchronous, async: true);

        Assert.Equal(["2:a:20", "3:b:30", "4:c:0", "5:a:10", "6:d:6", "7:d:70"], DeltaRows(blocking));
        Assert.Equal(DeltaRows(blocking), DeltaRows(asynchronous));
        Assert.Equal(LogFiles(blocking), LogFiles(asynchronous));
    }

    [Theory]
    [InlineData("append")]
    [InlineData("update")]
    [InlineData("merge")]
    public async Task A_Delta_change_cancelled_while_the_engine_writes_leaves_the_table_and_no_file(string operation)
    {
        using var dir = new TempDirectory("delta-async-cancel-");
        string table = DeltaTable(dir, "t", more: CancelRows);
        string[] rows = DeltaRows(table), log = LogFiles(table), files = Files(table, "_delta_log");
        using var cancel = new CancellationTokenSource();
        Task change = operation switch
        {
            "append" => DeltaKernelWrite.WriteAsync(table, Cancelling(Many(CancelRows), cancel, CancelRows * 3 / 4), KernelWriteMode.Append, null, null, null, false, null,
                null, null, async: true, cancel.Token).AsTask(),
            "update" => DeltaKernelUpdate.UpdateAsync(table, Handle(Col("part") == "a"),
                [("x", Handle(CancellingX(cancel, CancelRows / 4)))], null, async: true, cancel.Token).AsTask(),
            _ => DeltaKernelMerge.MergeAsync(table, Cancelling([new(2, "a", 9), new(9, "e", 9)], cancel, 1), ["id"], [], false, null, async: true,
                cancel.Token).AsTask(),
        };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => change);

        Assert.True(cancel.IsCancellationRequested);
        Assert.Equal(rows, DeltaRows(table));
        Assert.Equal(log, LogFiles(table));
        Assert.Equal(files, Files(table, "_delta_log"));
    }
}
