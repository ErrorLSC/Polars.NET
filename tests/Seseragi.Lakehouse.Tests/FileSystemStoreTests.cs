using Kaminari.Seseragi.Files;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// <see cref="FileSystemStore"/>: a file system as a store of datasets — URLs below its root handed over relative,
/// listings at any depth where the file system can, files opened by their ends and read at the version first seen.
/// </summary>
public sealed class FileSystemStoreTests : IDisposable
{
    private const string Root = "mem://bucket";

    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-fsstore-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static byte[] File(long first, int rows)
    {
        var schema = new Apache.Arrow.Schema([new Field("id", Int64Type.Default, true)], null);
        var ids = new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => first + i)).Build();
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { RowGroupRows = Math.Max(1, rows / 3) }))
        {
            writer.Write(new RecordBatch(schema, [ids], rows));
            writer.Complete();
        }
        return stream.ToArray();
    }

    private static List<long> Ids(ParquetDataset dataset, int threads = 4)
    {
        using var reader = dataset.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads });
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) ids.AddRange(((Int64Array)batch.Column(0)).Values.ToArray());
        }
        return ids;
    }

    [Fact]
    public async Task ADatasetBelowTheRoot_IsListedAndRead()
    {
        var fs = new LocalFileSystem(_dir);
        fs.Overwrite("data/a b.parquet", File(0, 100));
        fs.Overwrite("data/sub/c%20d.parquet", File(100, 100));
        fs.Overwrite("data/notes.txt", "x"u8.ToArray());
        var store = new FileSystemStore(fs, Root + "/");
        Assert.Equal(Root, store.Root);
        using var all = ParquetDataset.Open($"{Root}/data/**/*.parquet", new ParquetDatasetOptions { Store = store });
        Assert.Equal([$"{Root}/data/a b.parquet", $"{Root}/data/sub/c%20d.parquet"], all.Files.Select(f => f.Path));
        Assert.Equal(Enumerable.Range(0, 200).Select(i => (long)i), Ids(all));
        using var top = ParquetDataset.Open($"{Root}/data/*.parquet", new ParquetDatasetOptions { Store = store });
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i), Ids(top, 1));
        // A file named alone is opened by its end; one outside the root is refused.
        using var one = ParquetDataset.Open($"{Root}/data/sub/c%20d.parquet", new ParquetDatasetOptions { Store = store });
        Assert.Equal(100, Ids(one).Count);
        Assert.Throws<ArgumentException>(() => ParquetDataset.Open("mem://other/x.parquet", new ParquetDatasetOptions { Store = store }));
        Assert.Null(await store.StatAsync($"{Root}/data/missing.parquet"));
        Assert.Equal(new FileInfo(Path.Combine(_dir, "data", "a b.parquet")).Length, (await store.StatAsync($"{Root}/data/a b.parquet"))!.Value.Size);
    }

    [Fact]
    public void AFileSystemListingOneDirectoryAtATime_CannotListRecursively()
    {
        var local = new LocalFileSystem(_dir);
        local.Overwrite("d/a.parquet", File(0, 10));
        var store = new FileSystemStore(new OneLevel(local), Root);
        using var top = ParquetDataset.Open($"{Root}/d/*.parquet", new ParquetDatasetOptions { Store = store });
        Assert.Equal(10, Ids(top).Count);
        Assert.Throws<NotSupportedException>(() => ParquetDataset.Open($"{Root}/d/**/*.parquet", new ParquetDatasetOptions { Store = store }));
        // Without tails, a file named alone (no size) cannot be opened.
        Assert.Throws<NotSupportedException>(() => ParquetDataset.Open($"{Root}/d/a.parquet", new ParquetDatasetOptions { Store = store }));
    }

    /// <summary>Asynchronously, a file is read at the version its end was read at: a file replaced since fails, naming it.</summary>
    [Fact]
    public void Versions_AreRequired_OfLaterReads()
    {
        var fs = new Versioned(new LocalFileSystem(_dir));
        fs.Overwrite("v/a.parquet", File(0, 20_000));
        fs.Overwrite("v/b.parquet", File(20_000, 20_000));
        var store = new FileSystemStore(fs, Root);
        using var dataset = ParquetDataset.Open($"{Root}/v/*.parquet", new ParquetDatasetOptions { Store = store });
        Assert.Equal(40_000, Ids(dataset).Count);
        Assert.True(fs.VersionedReads > 0);
        fs.Overwrite("v/b.parquet", File(70_000, 20_000));
        var error = Assert.ThrowsAny<IOException>(() => Ids(dataset));
        Assert.Contains($"{Root}/v/b.parquet", error.Message);
        Assert.Contains("changed", error.Message);
    }

    /// <summary>A file opened by its end serves the end from memory, and requires that end's version of later reads.</summary>
    [Fact]
    public async Task AFileOpenedByItsEnd_ServesItFromMemory_AndRequiresItsVersion()
    {
        var fs = new Versioned(new LocalFileSystem(_dir));
        byte[] bytes = File(0, 50_000);
        Assert.True(bytes.Length > FileSystemStore.TailRead);
        fs.Overwrite("f.parquet", bytes);
        var store = new FileSystemStore(fs, Root);
        IRandomAccess source = (await store.OpenAsync($"{Root}/f.parquet"))!;
        using var owner = (IDisposable)source; // the source holds the end it read
        Assert.Equal(bytes.Length, source.Length);
        byte[] end = new byte[100];
        Assert.Equal(100, await source.ReadAtAsync(bytes.Length - 100, end, default));
        Assert.Equal(bytes[^100..], end);
        Assert.Equal(0, fs.RangeReads); // from the end read when opened
        fs.Overwrite("f.parquet", bytes); // another version
        var error = await Assert.ThrowsAnyAsync<IOException>(async () => await source.ReadAtAsync(0, new byte[100], default));
        Assert.Contains("changed", error.Message);
        // Released, the end is no longer served.
        owner.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await source.ReadAtAsync(bytes.Length - 100, end, default));
    }

    /// <summary>A writable file system's store writes through it: whole files at commit, below the root; a read-only one refuses.</summary>
    [Fact]
    public async Task FilesAreWritten_ThroughAWritableFileSystem()
    {
        var store = new FileSystemStore(new LocalFileSystem(_dir), Root);
        byte[] content = [.. Enumerable.Range(0, 70_000).Select(i => (byte)i)];
        await using (FileWriteStream stream = store.OpenWrite($"{Root}/k=1/part.bin", createOnly: true))
        {
            await stream.WriteAsync(content);
            Assert.False(System.IO.File.Exists(Path.Combine(_dir, "k=1", "part.bin")));
            Assert.True(await stream.CommitAsync());
        }
        Assert.Equal(content, System.IO.File.ReadAllBytes(Path.Combine(_dir, "k=1", "part.bin")));
        using (FileWriteStream again = store.OpenWrite($"{Root}/k=1/part.bin", createOnly: true))
        {
            again.Write([1]);
            Assert.False(again.Commit());
        }
        List<string> listed = [];
        await foreach (StoredFile file in store.ListAsync(Root, recursive: true)) listed.Add(file.Path);
        Assert.Equal([$"{Root}/k=1/part.bin"], listed);
        Assert.True(await store.DeleteAsync($"{Root}/k=1/part.bin"));
        Assert.False(await store.DeleteAsync($"{Root}/k=1/part.bin"));
        Assert.Throws<ArgumentException>(() => store.OpenWrite("mem://other/f.bin", createOnly: true));

        var readOnly = new FileSystemStore(new OneLevel(new LocalFileSystem(_dir)), Root);
        Assert.Throws<NotSupportedException>(() => readOnly.OpenWrite($"{Root}/f.bin", createOnly: true));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await readOnly.DeleteAsync($"{Root}/f.bin"));
    }

    /// <summary>A file system with only the read contract (one directory at a time, no tails).</summary>
    private sealed class OneLevel(IFileSystem inner) : IFileSystem
    {
        public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
            inner.ListAsync(directory, startFrom, async, cancellationToken);

        public ValueTask<bool> TryReadAllAsync(string path, System.Buffers.IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
            inner.TryReadAllAsync(path, into, async, cancellationToken);

        public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken) =>
            inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
    }

    /// <summary>A local file system with versions (a counter per write), read asynchronously, conditions checked.</summary>
    private sealed class Versioned(LocalFileSystem inner) : ForwardingFileSystem(inner)
    {
        private readonly Dictionary<string, int> _versions = [];
        private int _versionedReads, _rangeReads;

        public int RangeReads => Volatile.Read(ref _rangeReads);

        public int VersionedReads => Volatile.Read(ref _versionedReads);

        private string Version(string path)
        {
            lock (_versions) return _versions.GetValueOrDefault(path).ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        public override async ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
        {
            await base.OverwriteAsync(path, content, async, cancellationToken);
            lock (_versions) _versions[path] = _versions.GetValueOrDefault(path) + 1;
        }

        public override async ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _rangeReads);
            if (version is not null)
            {
                Interlocked.Increment(ref _versionedReads);
                if (version != Version(path)) throw new IOException("the file changed while it was read");
            }
            return await base.ReadRangeAsync(path, offset, destination, null, async, cancellationToken) is { } read
                ? read with { Version = Version(path) }
                : null;
        }

        public override async ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken) =>
            await base.ReadTailAsync(path, length, async, cancellationToken) is { } tail ? new FileTail(tail.Memory, tail.Size, Version(path), owner: tail) : null;
    }}
