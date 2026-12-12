using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Parquet;

namespace Seseragi.Lakehouse.Tests;

public sealed class ParquetFootersTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-footers-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    /// <summary>A Parquet file of <paramref name="rows"/> ids; with <paramref name="big"/>, a footer longer than the first tail read.</summary>
    private static byte[] Parquet(int rows, bool big = false, ParquetEncryptionOptions? encryption = null)
    {
        var schema = new Apache.Arrow.Schema([new Field("id", Int64Type.Default, true)], null);
        var ids = new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => (long)i)).Build();
        using var stream = new MemoryStream();
        var options = new ParquetWriteOptions
        {
            Metadata = big ? new Dictionary<string, string> { ["big"] = new('x', 100_000) } : null,
            Encryption = encryption,
        };
        using (var writer = ParquetWriter.Create(stream, schema, options))
        {
            writer.Write(new RecordBatch(schema, [ids], rows));
            writer.Complete();
        }
        return stream.ToArray();
    }

    /// <summary>Counts the calls a reader makes; reads tails only when told it may.</summary>
    private sealed class Counting(IWritableFileSystem inner, bool tails) : ForwardingFileSystem(inner)
    {
        public int Lists, Tails, Ranges;

        public override bool CanReadTails => tails;

        public override ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Tails);
            return base.ReadTailAsync(path, length, async, cancellationToken);
        }

        public override ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Lists);
            return base.ListAsync(directory, startFrom, async, cancellationToken);
        }

        public override ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Ranges);
            return base.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
        }
    }

    private static readonly string Table = Path.Combine(AppContext.BaseDirectory, "TestData", "app-txn-checkpoint");

    private static string[] DataFiles() =>
        [.. Directory.EnumerateFiles(Table, "*.parquet", SearchOption.AllDirectories)
            .Where(f => !f.Contains("_delta_log", StringComparison.Ordinal))
            .Select(f => Path.GetRelativePath(Table, f).Replace('\\', '/'))
            .Order(StringComparer.Ordinal)];

    [Fact]
    public void AFileSystemThatReadsTails_IsNeverListed_AndReadOncePerFile()
    {
        string[] files = DataFiles();
        Assert.True(files.Length >= 2 && files.Select(f => f.LastIndexOf('/') >= 0 ? f[..f.LastIndexOf('/')] : "").Distinct().Count() >= 2);
        var local = new LocalFileSystem(Table);
        var withTails = new Counting(local, tails: true);
        var listed = new Counting(local, tails: false);

        var fromTails = ParquetFooters.Read(withTails, files);
        var fromListing = ParquetFooters.Read(listed, files);

        Assert.Equal((0, files.Length, 0), (withTails.Lists, withTails.Tails, withTails.Ranges));
        Assert.Equal(files.Select(f => f.LastIndexOf('/') >= 0 ? f[..f.LastIndexOf('/')] : "").Distinct().Count(), listed.Lists);
        Assert.Equal(0, listed.Tails);
        for (int i = 0; i < files.Length; i++)
        {
            Assert.Equal(new FileInfo(Path.Combine(Table, files[i])).Length, fromTails[i].Size);
            Assert.Equal(fromListing[i].Size, fromTails[i].Size);
            Assert.Equal(fromListing[i].Footer.RowCount, fromTails[i].Footer.RowCount);
        }
    }

    /// <summary>Answers every ranged read one byte short (a file cut while it is read).</summary>
    private sealed class Short(IWritableFileSystem inner) : ForwardingFileSystem(inner)
    {
        public override async ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken) =>
            await base.ReadRangeAsync(path, offset, destination[..^1], version, async, cancellationToken).ConfigureAwait(false);
    }

    [Fact]
    public void A_footer_beyond_the_tail_read_short_is_refused()
    {
        string file = DataFiles()[0];
        byte[] whole = File.ReadAllBytes(Path.Combine(Table, file));
        using var end = new FileTail(whole[^16..], whole.Length); // the footer's length and magic only: the footer is read apart
        var local = new LocalFileSystem(Table);
        Assert.True(ParquetFooters.FooterFromTail(local, file, end).RowCount > 0);
        string message = Assert.Throws<ParquetFormatException>(() => ParquetFooters.FooterFromTail(new Short(local), file, end)).Message;
        Assert.StartsWith($"{file} ended early: ", message);
        Assert.EndsWith("(it may have changed while it was read).", message);
    }

    [Fact]
    public void AMissingFile_IsReported_EitherWay()
    {
        var local = new LocalFileSystem(Table);
        string[] files = [.. DataFiles().Take(1), "nowhere/part-missing.parquet"];
        Assert.Contains("does not exist", Assert.Throws<FileNotFoundException>(() => ParquetFooters.Read(new Counting(local, true), files)).Message);
        Assert.Contains("does not exist", Assert.Throws<FileNotFoundException>(() => ParquetFooters.Read(new Counting(local, false), files)).Message);
    }

    [Fact]
    public void AFooterLongerThanTheTail_TakesOneMoreRead()
    {
        var local = new LocalFileSystem(Table);
        string file = DataFiles()[0];
        long size = new FileInfo(Path.Combine(Table, file)).Length;
        using FileTail full = local.ReadTail(file, ParquetMetadata.TailGuess)!;
        var counting = new Counting(local, tails: true);
        using var end = new FileTail(full.Memory[^16..], size);
        ParquetMetadata footer = ParquetFooters.FooterFromTail(counting, file, end);
        Assert.Equal(ParquetFooters.FooterFromTail(local, file, full).RowCount, footer.RowCount);
        Assert.Equal(1, counting.Ranges);
    }

    [Fact]
    public void LocalTails_AreTheEndAndTheSize()
    {
        string root = Path.Combine(Path.GetTempPath(), $"tails_{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        try
        {
            var fs = new LocalFileSystem(root);
            fs.Overwrite("a.bin", new byte[] { 1, 2, 3, 4, 5 });
            using (FileTail tail = fs.ReadTail("a.bin", 2)!)
            {
                Assert.Equal([4, 5], tail.Span.ToArray());
                Assert.Equal(5, tail.Size);
            }
            using (FileTail all = fs.ReadTail("a.bin", 99)!) Assert.Equal([1, 2, 3, 4, 5], all.Span.ToArray());
            Assert.Null(fs.ReadTail("none.bin", 2));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public void SuffixAnswers_GiveTheSize_FromTheContentRange_OrTheWholeBody()
    {
        Assert.Equal((Range.All, 1000L), Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes 900-999/1000", 100, 100));
        // The whole object sent: its end, of the length asked (all of it when shorter).
        var whole = Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.OK, null, 250, 100)!.Value;
        Assert.Equal((150, 100, 250L), (whole.Tail.GetOffsetAndLength(250).Offset, whole.Tail.GetOffsetAndLength(250).Length, whole.Size));
        Assert.Equal((Range.All, 50L), Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.OK, null, 50, 100));
        Assert.Equal(0, Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes */0", 0, 100)!.Value.Size);
        Assert.Null(Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "nonsense", 100, 100));
        Assert.Null(Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, null, 100, 100));
        // A body longer than the size the answer gives is not believed (the end is read by the object's properties).
        Assert.Null(Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes 0-99/50", 100, 100));
        // An empty object in any form; a range that is not the object's end, or not the body's length, is not a tail.
        Assert.Equal((Range.All, 0L), Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes 0--1/0", 0, 100));
        Assert.Null(Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes */5", 0, 100));
        Assert.Null(Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes 0-99/1000", 100, 100));
        Assert.Null(Kaminari.Seseragi.Lakehouse.Storage.ObjectStoreClient.SuffixAnswer(System.Net.HttpStatusCode.PartialContent, "bytes 900-999/1000", 50, 100));
    }

    [Fact]
    public void FootersLongerThanTheTail_AreRead_OnBothBranches()
    {
        var local = new LocalFileSystem(_dir);
        local.Overwrite("a/big.parquet", Parquet(10, big: true));
        local.Overwrite("a/small.parquet", Parquet(20));
        local.Overwrite("b/big.parquet", Parquet(30, big: true));
        string[] files = ["b/big.parquet", "a/small.parquet", "a/big.parquet"];
        var withTails = new Counting(local, tails: true);
        var listed = new Counting(local, tails: false);

        var fromTails = ParquetFooters.Read(withTails, files);
        var fromListing = ParquetFooters.Read(listed, files);

        // A footer inside the tail costs no read; one beyond it, one more read.
        Assert.Equal((0, 3, 2), (withTails.Lists, withTails.Tails, withTails.Ranges));
        Assert.Equal((2, 0, 5), (listed.Lists, listed.Tails, listed.Ranges));
        Assert.Equal([30L, 20, 10], fromTails.Select(f => f.Footer.RowCount));
        Assert.Equal([30L, 20, 10], fromListing.Select(f => f.Footer.RowCount));
        for (int i = 0; i < files.Length; i++)
        {
            Assert.Equal(new FileInfo(Path.Combine(_dir, files[i])).Length, fromTails[i].Size);
            Assert.Equal(fromTails[i].Size, fromListing[i].Size);
            Assert.Equal(files[i].Contains("big", StringComparison.Ordinal), fromTails[i].Footer.KeyValueMetadata.Any(p => p.Key == "big"));
        }
    }

    /// <summary>
    /// A local file system with versions (a counter per write) that replaces <paramref name="path"/> with
    /// <paramref name="replacement"/> right after its first read: a writer racing the reader. A read asking for another
    /// version than the file's fails, as an object store's conditional read does.
    /// </summary>
    private sealed class Replacing(LocalFileSystem inner, string path, byte[] replacement) : ForwardingFileSystem(inner)
    {
        private int _version, _reads;

        private string Current => Volatile.Read(ref _version).ToString(CultureInfo.InvariantCulture);

        private void Replace(string read)
        {
            if (read != path || Interlocked.Increment(ref _reads) != 1) return;
            Inner.Overwrite(path, replacement);
            Interlocked.Increment(ref _version);
        }

        public override async ValueTask<FileTail?> ReadTailAsync(string read, int length, bool async, CancellationToken cancellationToken)
        {
            string version = Current;
            FileTail? tail = await base.ReadTailAsync(read, length, async, cancellationToken);
            Replace(read);
            return tail is null ? null : new FileTail(tail.Memory, tail.Size, version, owner: tail);
        }

        public override async ValueTask<FileRead?> ReadRangeAsync(string read, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken)
        {
            string current = Current;
            if (version is not null && version != current) throw new IOException($"{read}: the file changed while it was read.");
            FileRead? answer = await base.ReadRangeAsync(read, offset, destination, null, async, cancellationToken);
            Replace(read);
            return answer is { } got ? got with { Version = current } : null;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AFileReplacedBetweenItsTwoReads_IsRefused(bool tails)
    {
        // The footer lies beyond the first read: the second read asks for the version the first one saw.
        var local = new LocalFileSystem(_dir);
        local.Overwrite("big.parquet", Parquet(10, big: true));
        var replacing = new Replacing(local, "big.parquet", Parquet(5000, big: true));
        IOException e = tails
            ? Assert.Throws<IOException>(() => ParquetFooters.Read(new Counting(replacing, tails: true), ["big.parquet"]))
            : Assert.Throws<IOException>(() => ParquetFooters.ReadFooter(replacing, "big.parquet", new FileInfo(Path.Combine(_dir, "big.parquet")).Length));
        Assert.Contains("changed", e.Message);
    }

    [Fact]
    public void ASmallFileWithoutPar1AtItsStart_IsRefused_OnEveryPath()
    {
        byte[] bytes = Parquet(10);
        Assert.True(bytes.Length <= ParquetMetadata.TailGuess);
        "JUNK"u8.CopyTo(bytes);
        var local = new LocalFileSystem(_dir);
        local.Overwrite("d/cut.parquet", bytes);
        Assert.Equal(10, ParquetMetadata.Parse(bytes.AsSpan(bytes.Length - 8 - BitConverter.ToInt32(bytes, bytes.Length - 8), BitConverter.ToInt32(bytes, bytes.Length - 8))).RowCount);
        Exception[] refusals =
        [
            Assert.Throws<ParquetFormatException>(() => ParquetFooters.Read(new Counting(local, tails: true), ["d/cut.parquet"])),
            Assert.Throws<ParquetFormatException>(() => ParquetFooters.Read(new Counting(local, tails: false), ["d/cut.parquet"])),
            Assert.Throws<ParquetFormatException>(() => ParquetFooters.ReadFooter(local, "d/cut.parquet", bytes.Length)),
        ];
        Assert.All(refusals, e => Assert.Equal("d/cut.parquet is not a Parquet file (no PAR1 at the start).", e.Message));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnEncryptedFile_IsRefused_NamingIt(bool plaintextFooter)
    {
        byte[] key = [.. Enumerable.Range(0, 16).Select(i => (byte)i)];
        var local = new LocalFileSystem(_dir);
        local.Overwrite("e/secret.parquet", Parquet(10, encryption: new ParquetEncryptionOptions(key) { PlaintextFooter = plaintextFooter }));
        Exception[] refusals =
        [
            Assert.Throws<ParquetFormatException>(() => ParquetFooters.Read(new Counting(local, tails: true), ["e/secret.parquet"])),
            Assert.Throws<ParquetFormatException>(() => ParquetFooters.Read(new Counting(local, tails: false), ["e/secret.parquet"])),
        ];
        Assert.All(refusals, e => Assert.StartsWith("e/secret.parquet is encrypted (Parquet modular encryption)", e.Message));
    }
}
