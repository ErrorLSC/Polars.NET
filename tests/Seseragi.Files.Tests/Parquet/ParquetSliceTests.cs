using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// A row group of many rows read on several threads decodes its columns in slices of whole batches side by side, each
/// from the page holding its first row (by the pages' headers, or the offset index where they do not give the rows):
/// the same rows in the same batches as one thread reading the columns whole, read synchronously or not, whatever the
/// page layout, codec or kind of column. A row group one of whose columns cannot be sliced (a nested column without
/// an offset index), with rows selected, read on one thread, or of an encrypted file, decodes whole.
/// </summary>
public sealed class ParquetSliceTests
{
    private const int Rows = 5_000, BatchSize = 250, SliceTarget = 1_000;

    /// <summary>Small batches and slices: a file of a few thousand rows makes several slices of 4 batches.</summary>
    private static ParquetReadOptions Options(int threads) => new() { MaxDegreeOfParallelism = threads, BatchSize = BatchSize, SliceTarget = SliceTarget };

    private static (List<string> Rows, List<int> Batches, int Slices) Read(byte[] bytes, ParquetReadOptions options, ParquetDecryptionOptions? keys = null)
    {
        using ParquetFile file = ParquetFile.Open(bytes, keys);
        using ParquetReader reader = file.OpenReader(options);
        List<string> rows = [];
        List<int> batches = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                rows.AddRange(ArrowRender.Rows(batch));
                batches.Add(batch.Length);
            }
        }
        return (rows, batches, reader.SlicesDecoded);
    }

    private static async Task<(List<string> Rows, List<int> Batches, int Slices)> ReadAsync(byte[] bytes, ParquetReadOptions options)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using ParquetReader reader = file.OpenReader(options);
        List<string> rows = [];
        List<int> batches = [];
        await foreach (RecordBatch batch in reader.ReadBatchesAsync())
        {
            using (batch)
            {
                rows.AddRange(ArrowRender.Rows(batch));
                batches.Add(batch.Length);
            }
        }
        return (rows, batches, reader.SlicesDecoded);
    }

    private static byte[] Write(RecordBatch batch, ParquetWriteOptions options)
    {
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, batch.Schema, [batch], options with { LeaveOpen = true });
        return stream.ToArray();
    }

    private static IParquetCompression Codec(string codec) => codec switch
    {
        "none" => NoCompression.Instance,
        "zstd" => new ZstandardCompression(),
        _ => SnappyCompression.Instance,
    };

    /// <summary>Reads sliced (sync and async, 4 threads) and checks rows and batches against one thread; returns the slices.</summary>
    private static async Task<int> SameAsWhole(byte[] bytes, ParquetReadOptions? options = null)
    {
        options ??= Options(4);
        var (expected, cuts, none) = Read(bytes, options with { MaxDegreeOfParallelism = 1 });
        Assert.Equal(0, none);
        var (rows, batches, slices) = Read(bytes, options);
        Assert.Equal(expected, rows);
        Assert.Equal(cuts, batches);
        var (read, asyncBatches, asyncSlices) = await ReadAsync(bytes, options);
        Assert.Equal(expected, read);
        Assert.Equal(cuts, asyncBatches);
        Assert.Equal(slices, asyncSlices);
        return slices;
    }

    /// <summary>
    /// The dictionaries loaded reading whole (one thread) and in slices, and the slices that took their chunk's
    /// dictionary.
    /// </summary>
    private static (int Whole, int Sliced, int Took) DictionaryCounts(byte[] bytes, ParquetReadOptions options)
    {
        int Loaded(ParquetReadOptions read, out int took)
        {
            using ParquetFile file = ParquetFile.Open(bytes);
            using ParquetReader reader = file.OpenReader(read);
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            took = reader.SlicesTakingDictionary;
            return reader.DictionariesLoaded;
        }
        int whole = Loaded(options with { MaxDegreeOfParallelism = 1 }, out int none);
        Assert.Equal(0, none);
        return (whole, Loaded(options, out int took), took);
    }

    /// <summary>
    /// The slices of <paramref name="sliceRows"/> rows of the first row group that need its chunks' dictionaries, by
    /// the page headers (flat columns): of each chunk with one, its first slice, and those holding a page encoded by it.
    /// </summary>
    private static int SlicesNeedingDictionary(byte[] bytes, int sliceRows)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        RowGroup group = file.Thrift.RowGroups[0];
        int slices = (int)((group.NumRows + sliceRows - 1) / sliceRows), need = 0;
        foreach (ColumnChunk chunk in group.Columns)
        {
            ColumnMetaData meta = chunk.MetaData!;
            long at = meta.DictionaryPageOffset ?? meta.DataPageOffset, end = at + meta.TotalCompressedSize, row = 0;
            bool[] needed = new bool[slices];
            bool dictionary = false;
            while (at < end)
            {
                PageHeader header = PageHeader.Parse(bytes.AsSpan((int)at), out int length, skipStatistics: true);
                at += length + header.CompressedPageSize;
                if (header.Type == PageType.DictionaryPage)
                {
                    dictionary = true;
                    continue;
                }
                var (rows, encoding) = header.DataPageHeader is { } v1 ? (v1.NumValues, v1.Encoding) : (header.DataPageHeaderV2!.NumRows, header.DataPageHeaderV2.Encoding);
                if (encoding is ParquetEncoding.RleDictionary or ParquetEncoding.PlainDictionary)
                {
                    for (long k = row / sliceRows; k <= (row + rows - 1) / sliceRows; k++) needed[k] = true;
                }
                row += rows;
            }
            if (!dictionary) continue;
            needed[0] = true;
            need += needed.Count(n => n);
        }
        return need;
    }

    public static TheoryData<string, ParquetPageVersion, bool> Layouts()
    {
        TheoryData<string, ParquetPageVersion, bool> cases = [];
        foreach (string codec in (string[])["none", "snappy", "zstd"])
        foreach (ParquetPageVersion version in (ParquetPageVersion[])[ParquetPageVersion.V1, ParquetPageVersion.V2])
        foreach (bool pageIndex in (bool[])[false, true])
            cases.Add(codec, version, pageIndex);
        return cases;
    }

    /// <summary>
    /// Every kind of flat column (each skips the rows of its first page before a slice by its own encoding), pages of
    /// 300 rows cut across slices and batches: 5 slices of every column, the same rows and batches.
    /// </summary>
    [Theory]
    [MemberData(nameof(Layouts))]
    public async Task Flat_Columns_Of_Every_Kind_Decode_In_Slices(string codec, ParquetPageVersion version, bool pageIndex)
    {
        using RecordBatch batch = ParquetWriteData.Wide(3, Rows);
        byte[] bytes = Write(batch, new ParquetWriteOptions { Compression = Codec(codec), DataPageVersion = version, PageIndex = pageIndex, DataPageRows = 300 });
        Assert.Equal(batch.ColumnCount * 5, await SameAsWhole(bytes));
        var (whole, sliced, took) = DictionaryCounts(bytes, Options(4));
        Assert.Equal(whole, sliced);
        Assert.Equal(SlicesNeedingDictionary(bytes, SliceTarget), took);
    }

    /// <summary>
    /// A dictionary page shared by a column's slices, its later pages PLAIN (the dictionary full), nulls among the
    /// values; and the rows of slices whose first page starts exactly at their first row (pages of 250 rows).
    /// </summary>
    [Theory]
    [InlineData(300)]
    [InlineData(250)]
    public async Task Dictionaries_Are_Shared_By_The_Slices(int pageRows)
    {
        var random = new Random(5);
        var strings = new StringArray.Builder();
        var longs = new Int64Array.Builder();
        for (int i = 0; i < Rows; i++)
        {
            if (i % 7 == 3) strings.AppendNull();
            else strings.Append($"value-{random.Next(i / 2 + 1):D8}"); // few distinct ones first, then many
            longs.Append(random.Next(400));
        }
        var schema = new Schema([new Field("s", StringType.Default, true), new Field("l", Int64Type.Default, false)], null);
        using var batch = new RecordBatch(schema, [strings.Build(PooledArrowAllocator.Instance), longs.Build(PooledArrowAllocator.Instance)], Rows);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageRows = pageRows, DictionaryPageBytes = 16 * 1024 });
        Assert.Equal(2 * 5, await SameAsWhole(bytes));
        // "s" alone gets a dictionary, full after a few pages: loaded once, taken by the slices up to that page only.
        var (whole, sliced, took) = DictionaryCounts(bytes, Options(4));
        Assert.Equal((1, 1), (whole, sliced));
        int needed = SlicesNeedingDictionary(bytes, SliceTarget);
        Assert.InRange(needed, 2, 4);
        Assert.Equal(needed, took);
    }

    /// <summary>
    /// Every kind's dictionary (booleans, BYTE_ARRAY decimals, strings as views or not, fixed-size binary, integers),
    /// every page encoded by it: loaded once, taken by each of its 4 slices (of one row: those after the first skip the
    /// row of their page before theirs).
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Each_Kind_Of_Dictionary_Is_Loaded_Once_For_Its_Slices(bool viewTypes)
    {
        static HandBuiltParquet.Column Column(string name, ParquetType type, HandBuiltParquet.Dictionary dictionary) =>
            new([name], type, 1, 0, [1, 1], [], HandBuiltParquet.Indices(2, 0, 2), Encoding: ParquetEncoding.RleDictionary, Dictionary: dictionary,
                MorePages: [new([1, 1], [], HandBuiltParquet.Indices(2, 1, 0), ParquetEncoding.RleDictionary)]);
        SchemaElement[] schema =
        [
            HandBuiltParquet.Group("schema", 5, repetition: null),
            HandBuiltParquet.Leaf("flag", ParquetType.Boolean, FieldRepetition.Optional),
            new SchemaElement { Name = "amount", Type = ParquetType.ByteArray, Repetition = FieldRepetition.Optional, ConvertedType = ConvertedType.Decimal, Precision = 10, Scale = 2 },
            HandBuiltParquet.Leaf("text", ParquetType.ByteArray, FieldRepetition.Optional, ConvertedType.Utf8),
            new SchemaElement { Name = "code", Type = ParquetType.FixedLenByteArray, TypeLength = 2, Repetition = FieldRepetition.Optional },
            HandBuiltParquet.Leaf("n", ParquetType.Int32, FieldRepetition.Optional),
        ];
        byte[] file = HandBuiltParquet.Build(schema, 4,
            Column("flag", ParquetType.Boolean, new(3, [0b101])),
            // Big-endian two's complement: 12345, -1, 100000 (hundredths).
            Column("amount", ParquetType.ByteArray, new(3, [2, 0, 0, 0, 0x30, 0x39, 1, 0, 0, 0, 0xFF, 3, 0, 0, 0, 0x01, 0x86, 0xA0])),
            Column("text", ParquetType.ByteArray, new(3, HandBuiltParquet.Strings("a short one", "a dictionary entry longer than a view holds", "é"))),
            Column("code", ParquetType.FixedLenByteArray, new(3, [1, 2, 3, 4, 5, 6])),
            Column("n", ParquetType.Int32, new(3, HandBuiltParquet.Int32s(20, 21, 22))));
        ParquetReadOptions options = Options(4) with { BatchSize = 1, SliceTarget = 1, ViewTypes = viewTypes };
        Assert.Equal(5 * 4, await SameAsWhole(file, options));
        Assert.Equal((5, 5, 5 * 4), DictionaryCounts(file, options));
    }

    /// <summary>
    /// A dictionary that fails to load (a string not UTF-8, as views or not; a decimal or an INT8 too wide) fails a
    /// sliced read as it fails a whole one: the first slice loads it before its first page, even when no page is
    /// encoded by it (a slice that takes it later gets the same failure); what was loaded is released (the leak check).
    /// </summary>
    [Theory]
    [InlineData("view", true)]
    [InlineData("view", false)]
    [InlineData("string", true)]
    [InlineData("string", false)]
    [InlineData("decimal", true)]
    [InlineData("int8", true)]
    public void A_Damaged_Dictionary_Fails_As_It_Would_Read_Whole(string kind, bool laterPageUsesIt)
    {
        var (leaf, type, entries, plain) = kind switch
        {
            "decimal" => (new SchemaElement { Name = "v", Type = ParquetType.ByteArray, Repetition = FieldRepetition.Optional, ConvertedType = ConvertedType.Decimal, Precision = 2, Scale = 0 },
                ParquetType.ByteArray, (byte[])[1, 0, 0, 0, 0x05, 2, 0, 0, 0, 0x30, 0x39], (byte[])[1, 0, 0, 0, 0x07]),
            "int8" => (HandBuiltParquet.Leaf("v", ParquetType.Int32, FieldRepetition.Optional, ConvertedType.Int8),
                ParquetType.Int32, HandBuiltParquet.Int32s(1, 1000), HandBuiltParquet.Int32s(3)),
            _ => (HandBuiltParquet.Leaf("v", ParquetType.ByteArray, FieldRepetition.Optional, ConvertedType.Utf8),
                ParquetType.ByteArray, [.. HandBuiltParquet.Strings("fine"), 1, 0, 0, 0, 0xFF], HandBuiltParquet.Strings("plain")),
        };
        HandBuiltParquet.DataPage second = laterPageUsesIt ? new([1], [], HandBuiltParquet.Indices(1, 0), ParquetEncoding.RleDictionary) : new([1], [], plain);
        byte[] file = HandBuiltParquet.Build([HandBuiltParquet.Group("schema", 1, repetition: null), leaf], 2,
            new HandBuiltParquet.Column(["v"], type, 1, 0, [1], [], plain, Dictionary: new(2, entries), MorePages: [second]));
        string Error(int threads, out int slices)
        {
            using var parquet = ParquetFile.Open(new MemoryStream(file));
            using var reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 1, SliceTarget = 1, ViewTypes = kind != "string" });
            var e = Assert.Throws<ParquetFormatException>(() =>
            {
                foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            });
            slices = reader.SlicesDecoded;
            return e.Message;
        }
        string whole = Error(1, out int none);
        Assert.Equal(0, none);
        Assert.Equal(whole, Error(4, out int slices));
        Assert.Equal(2, slices);
    }

    /// <summary>A list of integers, a struct and a list of strings, with nulls and empty lists.</summary>
    private static RecordBatch Nested(int seed)
    {
        var random = new Random(seed);
        var lists = new ListArray.Builder(Int32Type.Default);
        var items = (Int32Array.Builder)lists.ValueBuilder;
        var texts = new ListArray.Builder(StringType.Default);
        var words = (StringArray.Builder)texts.ValueBuilder;
        var names = new StringArray.Builder();
        var values = new DoubleArray.Builder();
        var valid = new ArrowBuffer.BitmapBuilder();
        var ids = new Int64Array.Builder();
        int nulls = 0;
        for (int i = 0; i < Rows; i++)
        {
            ids.Append(i);
            switch (random.Next(10))
            {
                case 0:
                    lists.AppendNull();
                    break;
                case 1:
                    lists.Append();
                    break;
                default:
                    lists.Append();
                    for (int n = random.Next(1, 6); n > 0; n--)
                    {
                        if (random.Next(8) == 0) items.AppendNull();
                        else items.Append(random.Next());
                    }
                    break;
            }
            bool present = random.Next(9) != 0;
            valid.Append(present);
            nulls += present ? 0 : 1;
            if (present) names.Append($"n{random.Next(50)}");
            else names.AppendNull();
            values.Append(random.NextDouble());
            if (random.Next(7) == 0) texts.AppendNull();
            else
            {
                texts.Append();
                for (int n = random.Next(0, 4); n > 0; n--) words.Append($"w{random.Next(1000)}-{new string('x', random.Next(20))}");
            }
        }
        var structType = new StructType([new Field("name", StringType.Default, true), new Field("v", DoubleType.Default, false)]);
        var st = new StructArray(structType, Rows, [names.Build(PooledArrowAllocator.Instance), values.Build(PooledArrowAllocator.Instance)],
            valid.Build(PooledArrowAllocator.Instance), nulls);
        ListArray l = lists.Build(PooledArrowAllocator.Instance), ls = texts.Build(PooledArrowAllocator.Instance);
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("l", l.Data.DataType, true),
            new Field("st", structType, true), new Field("ls", ls.Data.DataType, true)], null);
        return new RecordBatch(schema, [ids.Build(PooledArrowAllocator.Instance), l, st, ls], Rows);
    }

    /// <summary>
    /// Nested columns slice by their offset index (pages that start records, their first rows); without one, the row
    /// group decodes whole, whatever the page version (a data page v2's row count is not trusted: a whole read never
    /// checks it).
    /// </summary>
    [Theory]
    [InlineData(ParquetPageVersion.V2, false, false)]
    [InlineData(ParquetPageVersion.V2, true, true)]
    [InlineData(ParquetPageVersion.V1, true, true)]
    [InlineData(ParquetPageVersion.V1, false, false)]
    public async Task Nested_Columns_Decode_In_Slices_Where_Their_Pages_Rows_Are_Known(ParquetPageVersion version, bool pageIndex, bool sliced)
    {
        using RecordBatch batch = Nested(9);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = version, PageIndex = pageIndex, DataPageRows = 300 });
        Assert.Equal(sliced ? batch.ColumnCount * 5 : 0, await SameAsWhole(bytes));
    }

    /// <summary>Row groups of 2,300 rows (3 slices, the last of 300 rows) and a last one of 400 (too few rows: whole).</summary>
    [Fact]
    public async Task Each_Row_Group_Of_Two_Slices_Or_More_Decodes_In_Slices()
    {
        using RecordBatch batch = Nested(4);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, RowGroupRows = 2_300, DataPageRows = 300 });
        Assert.Equal(batch.ColumnCount * 3 * 2, await SameAsWhole(bytes));
    }

    /// <summary>Row groups of fewer than two slices' rows (1,900 of slices of 1,000) decode whole.</summary>
    [Fact]
    public async Task Row_Groups_Of_Fewer_Than_Two_Slices_Decode_Whole()
    {
        using RecordBatch batch = Nested(4);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, RowGroupRows = 1_900, DataPageRows = 300 });
        Assert.Equal(0, await SameAsWhole(bytes));
    }

    /// <summary>A slice holds whole batches: batches of 300 rows make slices of 1,200 (at least the 1,000 asked).</summary>
    [Fact]
    public async Task Slices_Hold_Whole_Batches()
    {
        using RecordBatch batch = Nested(8);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, DataPageRows = 170 });
        Assert.Equal(batch.ColumnCount * 5, await SameAsWhole(bytes, Options(4) with { BatchSize = 300 }));
    }

    /// <summary>
    /// A slice's pages are read ahead from its first page on, as a whole chunk's are: skipping the rows before the slice
    /// in that page does not turn reading ahead off (each heavy chunk's slice still reads ahead at its end).
    /// </summary>
    [Fact]
    public void Slices_Read_Their_Pages_Ahead()
    {
        var strings = new StringArray.Builder();
        for (int i = 0; i < Rows; i++) strings.Append($"{i:D6}-{new string('v', 40)}");
        var schema = new Schema([new Field("s", StringType.Default, false)], null);
        using var batch = new RecordBatch(schema, [strings.Build(PooledArrowAllocator.Instance)], Rows);
        byte[] bytes = Write(batch, new ParquetWriteOptions { Dictionary = false, DataPageRows = 130 });
        using ParquetFile file = ParquetFile.Open(bytes);
        using ParquetReader reader = file.OpenReader(Options(4));
        foreach (RecordBatch b in reader.ReadBatches()) b.Dispose();
        Assert.Equal(5, reader.SlicesDecoded);
        Assert.Equal(5, reader.ChunksReadingAhead);
        Assert.Equal(5, reader.SlicesReadingAhead);
    }

    /// <summary>
    /// A flat chunk whose footer gives it more values than its pages' rows: the last slice reads what is left of it and
    /// fails as reading it whole does (two slices of one row each).
    /// </summary>
    [Fact]
    public void A_Chunk_With_More_Values_Than_Rows_Fails_In_Its_Last_Slice()
    {
        SchemaElement[] schema =
        [
            HandBuiltParquet.Group("schema", 1, repetition: null),
            HandBuiltParquet.Leaf("s", ParquetType.ByteArray, FieldRepetition.Optional, ConvertedType.Utf8),
        ];
        byte[] file = HandBuiltParquet.Build(schema, 2,
            new HandBuiltParquet.Column(["s"], ParquetType.ByteArray, 1, 0, [1, 1], [], HandBuiltParquet.Strings("a", "b"), FooterValues: 3));
        string Error(int threads, out int slices)
        {
            using var parquet = ParquetFile.Open(new MemoryStream(file));
            using var reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 1, SliceTarget = 1 });
            var e = Assert.ThrowsAny<ParquetFormatException>(() =>
            {
                foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            });
            slices = reader.SlicesDecoded;
            return e.Message;
        }
        string whole = Error(1, out int none);
        Assert.Equal(0, none);
        Assert.Contains("more values than its row group has rows", whole);
        Assert.Equal(whole, Error(4, out int slices));
        Assert.Equal(2, slices);
    }

    /// <summary>
    /// An offset index whose first rows disagree with a nested chunk's pages: its slices fail at the page (reading it
    /// whole does not use the index).
    /// </summary>
    [Fact]
    public void A_Wrong_Offset_Index_Fails_At_Its_Page()
    {
        using RecordBatch batch = Nested(7);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageRows = 300 });
        using (ParquetFile file = ParquetFile.Open(bytes))
        {
            ColumnChunk chunk = file.Thrift.RowGroups[0].Columns[1]; // l.list.element
            int at = (int)chunk.OffsetIndexOffset!.Value, length = chunk.OffsetIndexLength!.Value;
            OffsetIndex index = OffsetIndex.Parse(bytes.AsSpan(at, length));
            PageLocation[] pages = index.PageLocations;
            Assert.Equal(1_500, pages[5].FirstRowIndex);
            pages[5] = pages[5] with { FirstRowIndex = 1_501 };
            var writer = new Kaminari.Seseragi.Files.Parquet.Thrift.ThriftCompactWriter();
            index.Write(writer);
            byte[] damaged = writer.ToArray();
            Assert.Equal(length, damaged.Length);
            damaged.CopyTo(bytes, at);
        }
        Assert.Equal(Rows, Read(bytes, Options(1)).Rows.Count);
        using ParquetFile parquet = ParquetFile.Open(bytes);
        using ParquetReader reader = parquet.OpenReader(Options(4));
        var e = Assert.ThrowsAny<ParquetFormatException>(() =>
        {
            foreach (RecordBatch b in reader.ReadBatches()) b.Dispose();
        });
        Assert.Contains("a data page holds 300 rows; the offset index says 301", e.Message);
    }

    /// <summary>A footer giving a row group more rows than its flat chunk's pages hold: whole, failing as one thread does.</summary>
    [Fact]
    public void Pages_Of_Fewer_Rows_Than_Their_Row_Group_Decode_Whole()
    {
        SchemaElement[] schema =
        [
            HandBuiltParquet.Group("schema", 1, repetition: null),
            HandBuiltParquet.Leaf("s", ParquetType.ByteArray, FieldRepetition.Optional, ConvertedType.Utf8),
        ];
        byte[] file = HandBuiltParquet.Build(schema, 4,
            new HandBuiltParquet.Column(["s"], ParquetType.ByteArray, 1, 0, [1, 1], [], HandBuiltParquet.Strings("a", "b"), FooterValues: 4));
        string Error(int threads, out int slices)
        {
            using var parquet = ParquetFile.Open(new MemoryStream(file));
            using var reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 1, SliceTarget = 1 });
            var e = Assert.ThrowsAny<ParquetFormatException>(() =>
            {
                foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            });
            slices = reader.SlicesDecoded;
            return e.Message;
        }
        string whole = Error(1, out _);
        Assert.Equal(whole, Error(4, out int slices));
        Assert.Equal(0, slices);
    }

    /// <summary>A dataset's file on the dataset's one thread (its budget's): whole; on two, in slices.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(2, true)]
    public async Task A_Datasets_File_On_One_Thread_Decodes_Whole(int threads, bool sliced)
    {
        using RecordBatch batch = Nested(3);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageRows = 300 });
        var (expected, _, _) = Read(bytes, Options(1));
        using ParquetFile file = ParquetFile.Open(bytes);
        using var budget = new ReadBudget(threads, bytes: 1 << 20, buffers: 8);
        using var reader = new ParquetReader(file, Options(4), budget);
        RecordBatch[] batches = await reader.DecodeRowGroupAsync(0, useAsync: false, parallel: true, default);
        try
        {
            Assert.Equal(expected, ArrowRender.Rows(batches));
        }
        finally
        {
            foreach (RecordBatch b in batches) b.Dispose();
        }
        Assert.Equal(sliced ? batch.ColumnCount * 5 : 0, reader.SlicesDecoded);
    }

    /// <summary>A store's object, counting its reads (each a request: not a local source).</summary>
    private sealed class Remote(byte[] bytes) : Kaminari.Seseragi.Files.IO.IRandomAccess
    {
        public int Reads;

        public long Length => bytes.Length;

        public int ReadAt(long offset, Span<byte> destination)
        {
            Interlocked.Increment(ref Reads);
            int n = (int)Math.Min(destination.Length, bytes.Length - offset);
            bytes.AsSpan((int)offset, n).CopyTo(destination);
            return n;
        }

        public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ReadAt(offset, destination.Span));
    }

    /// <summary>
    /// From a store, slices cost no request of their own: a flat file's pages are walked in the chunks fetched; a nested
    /// column's offset index, never asked for by a full read, is not fetched for slices, and its row group decodes whole.
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void From_A_Store_Slices_Make_No_Request_Of_Their_Own(bool nested, bool sliced)
    {
        RecordBatch batch = nested ? Nested(5) : ParquetWriteData.Wide(5, Rows);
        byte[] bytes;
        using (batch) bytes = Write(batch, new ParquetWriteOptions { DataPageRows = 300 });
        (List<string> Rows, int Reads, int Slices) ReadFrom(int threads)
        {
            var remote = new Remote(bytes);
            using ParquetFile file = ParquetFile.Open(remote);
            int opened = remote.Reads;
            using ParquetReader reader = file.OpenReader(Options(threads));
            List<string> rows = [];
            foreach (RecordBatch b in reader.ReadBatches())
            {
                using (b) rows.AddRange(ArrowRender.Rows(b));
            }
            return (rows, remote.Reads - opened, reader.SlicesDecoded);
        }
        var (expected, wholeReads, _) = ReadFrom(1);
        var (rows, reads, slices) = ReadFrom(4);
        Assert.Equal(expected, rows);
        Assert.Equal(wholeReads, reads);
        Assert.Equal(sliced, slices > 0);
    }

    /// <summary>One thread, rows selected, or an encrypted file: whole.</summary>
    [Fact]
    public async Task Rows_Selected_One_Thread_Or_Encryption_Decode_Whole()
    {
        using RecordBatch batch = Nested(2);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, DataPageRows = 300 });
        Assert.Equal(0, await SameAsWhole(bytes, Options(4) with { Rows = RowRanges.Of([(10, 4_000)]) }));
        Assert.Equal(0, Read(bytes, Options(1)).Slices);

        byte[] key = [.. Enumerable.Range(0, 16).Select(i => (byte)i)];
        byte[] encrypted = Write(batch, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, DataPageRows = 300, Encryption = new ParquetEncryptionOptions(key) });
        var (expected, cuts, _) = Read(encrypted, Options(1), new ParquetDecryptionOptions(key));
        var (rows, batches, slices) = Read(encrypted, Options(4), new ParquetDecryptionOptions(key));
        Assert.Equal(expected, rows);
        Assert.Equal(cuts, batches);
        Assert.Equal(0, slices);
    }

    /// <summary>A page that fails its CRC check, inside a slice: the error a whole read gives.</summary>
    [Fact]
    public void A_Damaged_Page_Fails_As_It_Would_Read_Whole()
    {
        using RecordBatch batch = Nested(6);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, DataPageRows = 300 });
        using (ParquetFile file = ParquetFile.Open(bytes))
        {
            // A byte of the last value bytes of the "id" chunk's 9th page (its rows in the third slice).
            var meta = file.Thrift.RowGroups[0].Columns[0].MetaData!;
            long at = meta.DataPageOffset, end = at + meta.TotalCompressedSize;
            for (int page = 0; page < 8; page++)
            {
                var header = Kaminari.Seseragi.Files.Parquet.Metadata.PageHeader.Parse(bytes.AsSpan((int)at), out int length, skipStatistics: true);
                at += length + header.CompressedPageSize;
            }
            var ninth = Kaminari.Seseragi.Files.Parquet.Metadata.PageHeader.Parse(bytes.AsSpan((int)at), out int headerLength, skipStatistics: true);
            Assert.True(at + headerLength + ninth.CompressedPageSize <= end);
            bytes[at + headerLength + ninth.CompressedPageSize - 1] ^= 0x5a;
        }
        string Error(int threads)
        {
            using ParquetFile file = ParquetFile.Open(bytes);
            using ParquetReader reader = file.OpenReader(Options(threads) with { VerifyChecksums = true });
            return Assert.Throws<ParquetFormatException>(() => reader.ReadBatches().ToList()).Message;
        }
        string whole = Error(1);
        Assert.Contains("CRC", whole);
        Assert.Equal(whole, Error(4));
    }
}
