using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Pages read ahead (helpers read, check, decrypt and decompress the next pages of a chunk read whole while it decodes):
/// every codec, page format and encryption, from a file, from memory and from a mapping, reads what one thread reads;
/// a damaged page fails as it does read in order; a read stopped early lets its pages go.
/// </summary>
public sealed class ParquetReadAheadTests : IDisposable
{
    private static readonly byte[] Key = "0123456789012345"u8.ToArray();

    /// <summary>Fewer columns than the threads that read them (a column for every thread reads nothing ahead).</summary>
    private static readonly string[] Few = ["i64", "str", "dec30", "dict_str", "req_str"];

    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-parquet-ahead").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    public static TheoryData<string, ParquetPageVersion, string> Cases()
    {
        TheoryData<string, ParquetPageVersion, string> cases = [];
        foreach (string codec in (string[])["none", "snappy", "zstd", "gzip"])
        foreach (ParquetPageVersion version in (ParquetPageVersion[])[ParquetPageVersion.V1, ParquetPageVersion.V2])
        foreach (string encryption in (string[])["plain", "gcm", "ctr"])
            cases.Add(codec, version, encryption);
        return cases;
    }

    private static ParquetEncryptionOptions? Encryption(string encryption) => encryption switch
    {
        "gcm" => new ParquetEncryptionOptions(Key),
        "ctr" => new ParquetEncryptionOptions(Key) { Algorithm = ParquetEncryptionAlgorithm.AesGcmCtr },
        _ => null,
    };

    /// <summary>One row group of many small pages (every column's chunk read ahead).</summary>
    private static byte[] Write(string codec, ParquetPageVersion version, string encryption, int rows = 20_000)
    {
        using RecordBatch batch = ParquetWriteData.Wide(7, rows);
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, batch.Schema, [batch], new ParquetWriteOptions
        {
            Compression = codec switch
            {
                "none" => NoCompression.Instance,
                "zstd" => new ZstandardCompression(),
                "gzip" => new GzipCompression(),
                _ => SnappyCompression.Instance,
            },
            DataPageVersion = version,
            DataPageRows = 256,
            Encryption = Encryption(encryption),
            LeaveOpen = true,
        });
        return stream.ToArray();
    }

    private static (List<string> Rows, int Ahead, int Pages, int Chunks) Read(Func<ParquetFile> open, ParquetReadOptions options)
    {
        using ParquetFile file = open();
        using var reader = file.OpenReader(options);
        List<string> rows = ArrowRender.Rows(reader.ReadBatches());
        return (rows, reader.PagesReadAhead, reader.PagesRead, reader.ChunksReadingAhead);
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Pages_Read_Ahead_Read_As_One_Thread_Reads(string codec, ParquetPageVersion version, string encryption)
    {
        byte[] bytes = Write(codec, version, encryption);
        string path = Path.Combine(_dir, "f.parquet");
        File.WriteAllBytes(path, bytes);
        ParquetDecryptionOptions? keys = encryption == "plain" ? null : new(Key);
        foreach (bool checksums in (bool[])[false, true])
        {
            var one = new ParquetReadOptions { MaxDegreeOfParallelism = 1, VerifyChecksums = checksums, Columns = Few };
            var (expected, none, pagesRead, _) = Read(() => ParquetFile.Open(bytes, keys), one);
            Assert.Equal(20_000, expected.Count);
            Assert.Equal(0, none); // one thread: nothing to read ahead with
            // Pages take work besides decoding (decompressing, decrypting, checksums): read ahead.
            bool work = codec != "none" || encryption != "plain" || checksums;
            foreach (ParquetMemoryMap map in (ParquetMemoryMap[])[ParquetMemoryMap.Off, ParquetMemoryMap.On])
            {
                var many = new ParquetReadOptions { MaxDegreeOfParallelism = 8, VerifyChecksums = checksums, MemoryMap = map, Columns = Few };
                foreach (Func<ParquetFile> open in (Func<ParquetFile>[])[() => ParquetFile.Open(path, keys), () => ParquetFile.Open(bytes, keys)])
                {
                    var (rows, ahead, pages, chunks) = Read(open, many);
                    Assert.Equal(expected, rows);
                    Assert.Equal(pagesRead, pages); // pages read ahead count as read
                    // Whether a page is queued ahead depends on the threads free as it comes (a busy machine may leave
                    // none): the chunks set to read ahead do not (queuing itself: A_Chunk_Busy_At_Its_First_Page...).
                    if (work) Assert.True(chunks > 0, "no chunk reads ahead");
                    else Assert.Equal((0, 0), (ahead, chunks));
                }
            }
        }
        // Every column (45, more than the threads): the same rows; the row group's heavy chunks (at least 4/5 the
        // size of its largest) set to read ahead when pages take work besides decoding, whatever the column count.
        using ParquetFile whole = ParquetFile.Open(bytes, keys);
        using var reader = whole.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 8 });
        Assert.Equal(Read(() => ParquetFile.Open(bytes, keys), new ParquetReadOptions { MaxDegreeOfParallelism = 1 }).Rows, ArrowRender.Rows(reader.ReadBatches()));
        long[] sizes = [.. whole.Thrift.RowGroups[0].Columns.Select(c => c.MetaData!.TotalUncompressedSize)];
        int heavy = sizes.Count(size => 5 * size >= 4 * sizes.Max());
        Assert.InRange(heavy, 1, sizes.Length - 1);
        Assert.Equal(codec != "none" || encryption != "plain" ? heavy : 0, reader.ChunksReadingAhead);
    }

    /// <summary>
    /// Only a row group's heavy chunks, at least 4/5 the size of its largest (those it waits for), read ahead: one
    /// large column among small ones, two as large, one about 2/3 as large (not read ahead: the large one is the row
    /// group's wait), a small one read alone (the largest read then), one thread (none).
    /// </summary>
    [Fact]
    public void Only_The_Heavy_Chunks_Of_A_Row_Group_Read_Ahead()
    {
        const int rows = 20_000;
        var schema = new Apache.Arrow.Schema([new Field("big", StringType.Default, false), new Field("big2", StringType.Default, false),
            new Field("mid", StringType.Default, false), new Field("small", Int32Type.Default, false)], null);
        var big = new StringArray.Builder();
        var big2 = new StringArray.Builder();
        var mid = new StringArray.Builder();
        var small = new Int32Array.Builder();
        var random = new Random(5);
        for (int i = 0; i < rows; i++)
        {
            big.Append($"{i:D8}{Guid.NewGuid():N}{random.Next():D10}");
            big2.Append($"{random.Next():D10}{Guid.NewGuid():N}{i:D8}");
            mid.Append($"{Guid.NewGuid():N}"[..26] + $"{i:D8}");
            small.Append(i);
        }
        using var stream = new MemoryStream();
        using (var batch = new RecordBatch(schema, [big.Build(PooledArrowAllocator.Instance), big2.Build(PooledArrowAllocator.Instance),
            mid.Build(PooledArrowAllocator.Instance), small.Build(PooledArrowAllocator.Instance)], rows))
        {
            ParquetWriter.Write(stream, schema, [batch], new ParquetWriteOptions { Compression = SnappyCompression.Instance, DataPageRows = 256, LeaveOpen = true });
        }
        byte[] bytes = stream.ToArray();
        using (ParquetFile file = ParquetFile.Open(bytes))
        {
            long[] sizes = [.. file.Thrift.RowGroups[0].Columns.Select(c => c.MetaData!.TotalUncompressedSize)];
            // big and big2 within 4/5 of each other; mid below 4/5 of them but above half; small far below.
            Assert.True(5 * sizes[0] >= 4 * sizes[1] && 5 * sizes[1] >= 4 * sizes[0] && 5 * sizes[2] < 4 * Math.Min(sizes[0], sizes[1])
                && 2 * sizes[2] >= Math.Max(sizes[0], sizes[1]) && 5 * sizes[3] < 4 * sizes[2], string.Join(", ", sizes));
        }
        List<string> expected = Read(() => ParquetFile.Open(bytes), new ParquetReadOptions { MaxDegreeOfParallelism = 1 }).Rows;

        int Chunks(string[] columns, int threads)
        {
            using ParquetFile file = ParquetFile.Open(bytes);
            using var reader = file.OpenReader(new ParquetReadOptions { Columns = columns, MaxDegreeOfParallelism = threads });
            List<string> read = ArrowRender.Rows(reader.ReadBatches());
            if (columns.Length == 4) Assert.Equal(expected, read);
            return reader.ChunksReadingAhead;
        }

        Assert.Equal(1, Chunks(["big", "small"], 8));
        Assert.Equal(1, Chunks(["big", "mid", "small"], 8));
        Assert.Equal(2, Chunks(["big", "big2", "mid", "small"], 8));
        Assert.Equal(1, Chunks(["small"], 8));
        Assert.Equal(0, Chunks(["big", "big2", "mid", "small"], 1));
    }

    /// <summary>
    /// A read bounds the bytes of all its pages ahead by its threads (<see cref="Kaminari.Seseragi.Files.Parquet.Reading.PageReader.AheadBytesPerThread"/>
    /// each): held while they wait, at most one page past the bound, all given back once read.
    /// </summary>
    [Fact]
    public void A_Read_Bounds_The_Bytes_Of_Its_Pages_Ahead()
    {
        byte[] bytes = Write("zstd", ParquetPageVersion.V1, "plain", rows: 100_000);
        using ParquetFile file = ParquetFile.Open(bytes);
        long largest = 0;
        foreach (var chunk in file.Thrift.RowGroups[0].Columns)
        {
            var meta = chunk.MetaData!;
            long at = meta.DictionaryPageOffset ?? meta.DataPageOffset, end = at + meta.TotalCompressedSize;
            while (at < end)
            {
                var header = Kaminari.Seseragi.Files.Parquet.Metadata.PageHeader.Parse(bytes.AsSpan((int)at), out int length, skipStatistics: true);
                largest = Math.Max(largest, header.UncompressedPageSize);
                at += length + header.CompressedPageSize;
            }
        }
        using var reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 8, Columns = Few });
        Assert.Equal(100_000, reader.ReadBatches().Sum(b => { using (b) return b.Length; }));
        Assert.True(reader.ChunksReadingAhead > 0, "no chunk reads ahead");
        Assert.Equal(8L * Kaminari.Seseragi.Files.Parquet.Reading.PageReader.AheadBytesPerThread, reader.AheadBytes.Max);
        // Pages queued ahead (whenever a thread was free as they came) were counted against the read's bytes.
        Assert.InRange(reader.AheadBytes.Peak, reader.PagesReadAhead > 0 ? 1 : 0, reader.AheadBytes.Max - 1 + largest);
        Assert.Equal(0, reader.AheadBytes.Held);
    }

    private static string Body(Kaminari.Seseragi.Files.Parquet.Reading.Page page) =>
        $"{page.Header.Type} {page.Body.Length} {System.IO.Hashing.XxHash3.HashToUInt64(page.Body.Span):X16}";

    /// <summary>
    /// A chunk whose first page found no thread free (or a decode waiting for one) reads the pages after it ahead once
    /// that changes: the same pages, in order (encrypted: each page's ordinal in its modules' AAD, whoever reads it).
    /// </summary>
    [Theory]
    [InlineData("plain", "budget")]
    [InlineData("gcm", "budget")]
    [InlineData("plain", "decode")]
    [InlineData("ctr", "decode")]
    public void A_Chunk_Busy_At_Its_First_Page_Reads_The_Rest_Ahead(string encryption, string gate)
    {
        byte[] bytes = Write("zstd", ParquetPageVersion.V2, encryption);
        ParquetDecryptionOptions? keys = encryption == "plain" ? null : new(Key);
        using ParquetFile file = ParquetFile.Open(bytes, keys);
        var group = file.Thrift.RowGroups[0];
        var meta = group.Columns[0].MetaData!;
        long start = meta.DictionaryPageOffset ?? meta.DataPageOffset;
        ReadOnlyMemory<byte> chunk = bytes.AsMemory((int)start, (int)meta.TotalCompressedSize);
        string name = Name0();

        Kaminari.Seseragi.Files.Parquet.Reading.PageReader Open()
        {
            var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(chunk, meta.Codec, verifyChecksums: true);
            if (file.Decryptor?.ForChunk(group.Columns[0], 0, 0, name) is { } crypto) pages.UseDecryption(crypto);
            return pages;
        }

        List<string> inOrder = [];
        using (var pages = Open())
        {
            while (pages.TryNext(out var page)) inOrder.Add(Body(page));
        }
        Assert.True(inOrder.Count > 20, $"{inOrder.Count} pages");

        var budget = new Kaminari.Sazanami.Concurrency.WorkBudget(8);
        Kaminari.Sazanami.Concurrency.WorkGroup? decodes = null;
        Kaminari.Sazanami.Concurrency.Work? waiting = null;
        if (gate == "budget")
        {
            for (int i = 0; i < budget.Max; i++) Assert.True(budget.TryEnter());
        }
        else
        {
            // A group of its own with no helper able to start (its budget full): its item waits until dropped.
            var full = new Kaminari.Sazanami.Concurrency.WorkBudget(1);
            Assert.True(full.TryEnter());
            decodes = new Kaminari.Sazanami.Concurrency.WorkGroup(full);
            waiting = decodes.Fork(() => { });
        }
        List<string> seen = [];
        using (var pages = Open())
        {
            pages.UseReadAhead(budget, decodes);
            Assert.True(pages.TryNext(out var first));
            seen.Add(Body(first));
            Assert.Equal(0, pages.PagesReadAhead); // nothing could be queued at the first page
            if (gate == "budget")
            {
                for (int i = 0; i < budget.Max; i++) budget.Exit();
            }
            else Kaminari.Sazanami.Concurrency.WorkGroup.Drop(waiting!);
            // The second page queues the pages after it; with the reader paused, a helper of the pool takes one (on a
            // busy pool, a reader going on would do them all itself first: that is allowed, but shows nothing here).
            Assert.True(pages.TryNext(out var second));
            seen.Add(Body(second));
            Assert.True(pages.PagesReadAhead > 0, "no page was read ahead after the first");
            Assert.True(SpinWait.SpinUntil(() => budget.Peak > 0, TimeSpan.FromSeconds(30)), "no helper started");
            while (pages.TryNext(out var page)) seen.Add(Body(page));
            Assert.True(pages.ReadsAhead);
        }
        Assert.Equal(inOrder, seen);
        Assert.True(SpinWait.SpinUntil(() => budget.HasFree, TimeSpan.FromSeconds(30)), "a helper kept its thread");
    }

    /// <summary>
    /// Pages read ahead hold no more bytes than the read allows (a page enters whole whenever there is room, so at most
    /// one page past it), across the chunks sharing the budget; every byte given back when the pages are taken or a
    /// chunk is let go early.
    /// </summary>
    [Fact]
    public void Pages_Read_Ahead_Hold_No_More_Bytes_Than_The_Read_Allows()
    {
        byte[] bytes = Write("zstd", ParquetPageVersion.V1, "plain", rows: 100_000);
        using ParquetFile file = ParquetFile.Open(bytes);
        var meta = file.Thrift.RowGroups[0].Columns[0].MetaData!;
        long start = meta.DictionaryPageOffset ?? meta.DataPageOffset;
        ReadOnlyMemory<byte> chunk = bytes.AsMemory((int)start, (int)meta.TotalCompressedSize);
        var budget = new Kaminari.Sazanami.Concurrency.WorkBudget(8);

        Kaminari.Seseragi.Files.Parquet.Reading.PageReader Open(Kaminari.Sazanami.Concurrency.ByteBudget bytes)
        {
            var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(chunk, meta.Codec, verifyChecksums: true);
            pages.UseReadAhead(budget, bytes: bytes);
            return pages;
        }

        List<string> inOrder = [];
        int largest = 0;
        using (var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(chunk, meta.Codec, verifyChecksums: true))
        {
            while (pages.TryNext(out var page))
            {
                inOrder.Add(Body(page));
                largest = Math.Max(largest, page.Header.UncompressedPageSize);
            }
        }
        Assert.True(inOrder.Count > 50, $"{inOrder.Count} pages");

        foreach (long max in (long[])[1, 2L * largest, long.MaxValue])
        {
            // Two chunks taking turns, one budget.
            var held = new Kaminari.Sazanami.Concurrency.ByteBudget(max);
            List<string> a = [], b = [];
            using (var first = Open(held))
            using (var second = Open(held))
            {
                bool more = true;
                while (more)
                {
                    more = false;
                    if (first.TryNext(out var p)) { a.Add(Body(p)); more = true; }
                    if (second.TryNext(out var q)) { b.Add(Body(q)); more = true; }
                }
                Assert.True(first.PagesReadAhead > 0 && second.PagesReadAhead > 0, $"{max}: {first.PagesReadAhead}, {second.PagesReadAhead}");
            }
            Assert.Equal(inOrder, a);
            Assert.Equal(inOrder, b);
            Assert.Equal(0, held.Held);
            if (max != long.MaxValue) Assert.InRange(held.Peak, 1, max - 1 + largest);

            // Let go after a few pages, its pages ahead still queued.
            using (var early = Open(held))
            {
                for (int i = 0; i < 3; i++) Assert.True(early.TryNext(out _));
            }
            Assert.Equal(0, held.Held);
        }
    }

    /// <summary>
    /// Rows selected in a file without page indexes skip pages by their headers, in order: such reads never read ahead,
    /// on any number of threads.
    /// </summary>
    [Theory]
    [InlineData("zstd", "plain")]
    [InlineData("snappy", "gcm")]
    public void Rows_Selected_By_Headers_Are_Read_In_Order(string codec, string encryption)
    {
        using RecordBatch batch = ParquetWriteData.Wide(7, 20_000);
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, batch.Schema, [batch], new ParquetWriteOptions
        {
            Compression = codec == "zstd" ? new ZstandardCompression() : SnappyCompression.Instance,
            DataPageRows = 256,
            PageIndex = false,
            Encryption = Encryption(encryption),
            LeaveOpen = true,
        });
        byte[] bytes = stream.ToArray();
        ParquetDecryptionOptions? keys = encryption == "plain" ? null : new(Key);
        // From the first row on (pages are taken before the first skip), and after a skip.
        foreach (RowRanges rows in (RowRanges[])[RowRanges.Of([(0, 300), (3000, 500), (9000, 4000), (19_990, 10)]), RowRanges.Of([(10, 300), (9000, 4000)])])
        {
            var (expected, _, _, _) = Read(() => ParquetFile.Open(bytes, keys), new ParquetReadOptions { MaxDegreeOfParallelism = 1, Rows = rows });
            Assert.Equal(rows.RowCount, expected.Count);
            using ParquetFile file = ParquetFile.Open(bytes, keys);
            using var reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 8, Rows = rows });
            Assert.Equal(expected, ArrowRender.Rows(reader.ReadBatches()));
            Assert.True(reader.PagesSkipped > 0);
            Assert.Equal(0, reader.PagesReadAhead);
        }
    }


    /// <summary>A damaged chunk fails read ahead as it fails read in order: the same error, from the same page.</summary>
    [Theory]
    [InlineData("snappy", "plain")]
    [InlineData("zstd", "gcm")]
    [InlineData("none", "ctr")]
    public void A_Damaged_Page_Fails_As_It_Does_Read_In_Order(string codec, string encryption)
    {
        byte[] bytes = Write(codec, ParquetPageVersion.V1, encryption);
        ParquetDecryptionOptions? keys = encryption == "plain" ? null : new(Key);
        long start, length;
        using (ParquetFile file = ParquetFile.Open(bytes, keys))
        {
            var chunk = file.Thrift.RowGroups[0].Columns[0].MetaData!;
            (start, length) = (chunk.DictionaryPageOffset ?? chunk.DataPageOffset, chunk.TotalCompressedSize);
        }
        var random = new Random(3);
        int failed = 0;
        for (int damage = 0; damage < 12; damage++)
        {
            byte[] damaged = [.. bytes];
            damaged[start + length / 4 + random.NextInt64(length / 2)] ^= (byte)(1 << random.Next(8));
            string Failure(int threads)
            {
                try
                {
                    Read(() => ParquetFile.Open(damaged, keys), new ParquetReadOptions { MaxDegreeOfParallelism = threads, VerifyChecksums = true, Columns = [Name0()] });
                    return "no failure";
                }
                catch (Exception e)
                {
                    return $"{e.GetType().Name}: {e.Message}";
                }
            }
            string inOrder = Failure(1);
            Assert.Equal(inOrder, Failure(8));
            if (inOrder != "no failure") failed++;
        }
        Assert.True(failed >= 6, $"only {failed} of 12 damages were caught");
    }

    private static string Name0()
    {
        using RecordBatch batch = ParquetWriteData.Wide(7, 1);
        return batch.Schema.FieldsList[0].Name;
    }

    /// <summary>
    /// Bytes past a chunk's last page (padding, damage) are never reached when the chunk is read to its last value:
    /// headers parsed ahead that fail, fail only when their page is taken, as reading in order does.
    /// </summary>
    [Theory]
    [InlineData("plain")]
    [InlineData("gcm")]
    public void What_Lies_Past_The_Last_Page_Fails_Only_When_Reached(string encryption)
    {
        byte[] bytes = Write("snappy", ParquetPageVersion.V1, encryption);
        ParquetDecryptionOptions? keys = encryption == "plain" ? null : new(Key);
        using ParquetFile file = ParquetFile.Open(bytes, keys);
        var group = file.Thrift.RowGroups[0];
        var meta = group.Columns[0].MetaData!;
        long start = meta.DictionaryPageOffset ?? meta.DataPageOffset;
        byte[] chunk = [.. bytes.AsSpan((int)start, (int)meta.TotalCompressedSize), .. Enumerable.Repeat((byte)0xEE, 300)];
        string name = Name0();

        (int Pages, string Failure) Walk(bool ahead)
        {
            using var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(chunk, meta.Codec, verifyChecksums: true);
            if (file.Decryptor?.ForChunk(group.Columns[0], 0, 0, name) is { } crypto) pages.UseDecryption(crypto);
            if (ahead) pages.UseReadAhead(new Kaminari.Sazanami.Concurrency.WorkBudget(8));
            Assert.Equal(ahead, pages.ReadsAhead);
            int read = 0;
            try
            {
                while (pages.TryNext(out _)) read++;
                return (read, "no failure");
            }
            catch (Exception e)
            {
                return (read, $"{e.GetType().Name}: {e.Message}");
            }
        }

        var inOrder = Walk(ahead: false);
        Assert.True(inOrder.Pages > 20, $"{inOrder.Pages} pages");
        Assert.NotEqual("no failure", inOrder.Failure); // the padding is taken for a header once reached
        Assert.Equal(inOrder, Walk(ahead: true));
    }

    /// <summary>
    /// With every thread of the budget at work, nothing is queued ahead (helpers would find no thread as they start):
    /// the reader reads every page itself, the same pages, and the budget is left as it was.
    /// </summary>
    [Fact]
    public void A_Budget_With_No_Thread_Left_Reads_Nothing_Ahead()
    {
        byte[] bytes = Write("zstd", ParquetPageVersion.V2, "plain");
        using ParquetFile file = ParquetFile.Open(bytes);
        var meta = file.Thrift.RowGroups[0].Columns[0].MetaData!;
        long start = meta.DictionaryPageOffset ?? meta.DataPageOffset;
        ReadOnlyMemory<byte> chunk = bytes.AsMemory((int)start, (int)meta.TotalCompressedSize);

        (int Pages, int Ahead) Walk(Kaminari.Sazanami.Concurrency.WorkBudget? budget)
        {
            using var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(chunk, meta.Codec, verifyChecksums: true);
            if (budget is not null) pages.UseReadAhead(budget);
            int read = 0;
            while (pages.TryNext(out _)) read++;
            return (read, pages.PagesReadAhead);
        }

        var busy = new Kaminari.Sazanami.Concurrency.WorkBudget(2);
        Assert.True(busy.TryEnter() && busy.TryEnter());
        var inOrder = Walk(null);
        Assert.True(inOrder.Pages > 20, $"{inOrder.Pages} pages");
        Assert.Equal((inOrder.Pages, 0), Walk(busy));
        Assert.False(busy.HasFree);
        busy.Exit();
        Assert.True(Walk(busy).Ahead > 0); // a thread left: pages are queued ahead
        Assert.True(SpinWait.SpinUntil(() => busy.HasFree, TimeSpan.FromSeconds(30))); // and the threads helpers took are given back
    }

    /// <summary>
    /// While a decode of the read waits for a thread, nothing is queued ahead (a free thread takes the decode first):
    /// the reader reads every page itself; once none waits, pages are queued ahead again.
    /// </summary>
    [Fact]
    public void A_Decode_Waiting_For_A_Thread_Comes_Before_Pages_Read_Ahead()
    {
        byte[] bytes = Write("zstd", ParquetPageVersion.V2, "plain");
        using ParquetFile file = ParquetFile.Open(bytes);
        var meta = file.Thrift.RowGroups[0].Columns[0].MetaData!;
        long start = meta.DictionaryPageOffset ?? meta.DataPageOffset;
        ReadOnlyMemory<byte> chunk = bytes.AsMemory((int)start, (int)meta.TotalCompressedSize);
        var budget = new Kaminari.Sazanami.Concurrency.WorkBudget(8);

        (int Pages, int Ahead) Walk(Kaminari.Sazanami.Concurrency.WorkGroup? decodes)
        {
            using var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(chunk, meta.Codec, verifyChecksums: true);
            pages.UseReadAhead(budget, decodes);
            int read = 0;
            while (pages.TryNext(out _)) read++;
            return (read, pages.PagesReadAhead);
        }

        // A group of its own with no helper able to start (its budget full): its item waits until dropped.
        var full = new Kaminari.Sazanami.Concurrency.WorkBudget(1);
        Assert.True(full.TryEnter());
        var decodes = new Kaminari.Sazanami.Concurrency.WorkGroup(full);
        var waiting = decodes.Fork(() => { });
        var alone = Walk(null);
        Assert.True(alone.Pages > 20 && alone.Ahead > 0, $"{alone}");
        Assert.Equal((alone.Pages, 0), Walk(decodes));
        Kaminari.Sazanami.Concurrency.WorkGroup.Drop(waiting);
        Assert.True(Walk(decodes).Ahead > 0);
    }

    /// <summary>A read stopped after its first batch lets the pages read ahead go (helpers still at work included).</summary>
    [Theory]
    [InlineData("zstd", "plain")]
    [InlineData("snappy", "gcm")]
    public void A_Read_Stopped_Early_Lets_Its_Pages_Go(string codec, string encryption)
    {
        byte[] bytes = Write(codec, ParquetPageVersion.V2, encryption, rows: 100_000);
        ParquetDecryptionOptions? keys = encryption == "plain" ? null : new(Key);
        var options = new ParquetReadOptions { MaxDegreeOfParallelism = 8, BatchSize = 1000, Columns = Few };
        for (int i = 0; i < 20; i++)
        {
            using ParquetFile file = ParquetFile.Open(bytes, keys);
            using var reader = file.OpenReader(options);
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                Assert.Equal(1000, batch.Length);
                batch.Dispose();
                break;
            }
        }
        Assert.Equal(100_000, Read(() => ParquetFile.Open(bytes, keys), options).Rows.Count);
    }
}
