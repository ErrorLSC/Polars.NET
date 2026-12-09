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
/// from the page holding its first row (by the pages' headers, the offset index where they do not give the rows, or a
/// nested column's repetition levels without one, its records perhaps going on over pages): the same rows in the same
/// batches as one thread reading the columns whole, read synchronously or not, whatever the page layout, codec or kind
/// of column. A row group one of whose columns cannot be sliced, with rows selected, read on one thread, or of an
/// encrypted file, decodes whole.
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
        "gzip" => new GzipCompression(),
        "brotli" => new BrotliCompression(),
        "lz4raw" => new Lz4RawCompression(),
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
        ParquetReadOptions options = Options(4) with { BatchSize = 1, SliceTarget = 1, ViewTypes = viewTypes, MergeCoarseSlices = false };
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

    public static TheoryData<string, ParquetPageVersion, bool> NestedLayouts()
    {
        TheoryData<string, ParquetPageVersion, bool> cases = [];
        foreach (string codec in (string[])["none", "snappy", "gzip", "lz4raw", "zstd", "brotli"])
        foreach (ParquetPageVersion version in (ParquetPageVersion[])[ParquetPageVersion.V1, ParquetPageVersion.V2])
        foreach (bool pageIndex in (bool[])[false, true])
            cases.Add(codec, version, pageIndex);
        return cases;
    }

    /// <summary>
    /// Nested columns slice by their offset index (pages that start records, their first rows), or without one by their
    /// pages' repetition levels: a v2 page's stored uncompressed, a v1 page's from its start decompressed alone, which
    /// Brotli pages do not offer cheaply (their row group decodes whole).
    /// </summary>
    [Theory]
    [MemberData(nameof(NestedLayouts))]
    public async Task Nested_Columns_Decode_In_Slices_By_Their_Index_Or_Their_Levels(string codec, ParquetPageVersion version, bool pageIndex)
    {
        using RecordBatch batch = Nested(9);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = version, PageIndex = pageIndex, DataPageRows = 300, Compression = Codec(codec) });
        bool counted = !pageIndex && (version == ParquetPageVersion.V2 || codec != "brotli");
        Assert.Equal(pageIndex || counted ? batch.ColumnCount * 5 : 0, await SameAsWhole(bytes));
        Assert.Equal(counted ? 2 * 17 : 0, PagesCounted(bytes, Options(4))); // two list leaves of 17 pages (300 rows each)
    }

    private static int PagesCounted(byte[] bytes, ParquetReadOptions options)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using ParquetReader reader = file.OpenReader(options);
        foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
        return reader.PagesCounted;
    }

    /// <summary>
    /// The pages of a nested chunk counted from their repetition levels are those its offset index gives: the same
    /// offsets, sizes and first rows, none starting inside a record.
    /// </summary>
    [Theory]
    [InlineData("none", ParquetPageVersion.V1)]
    [InlineData("snappy", ParquetPageVersion.V1)]
    [InlineData("gzip", ParquetPageVersion.V1)]
    [InlineData("lz4raw", ParquetPageVersion.V1)]
    [InlineData("zstd", ParquetPageVersion.V1)]
    [InlineData("brotli", ParquetPageVersion.V2)]
    [InlineData("snappy", ParquetPageVersion.V2)]
    public void Pages_Counted_From_Levels_Are_The_Offset_Index_Pages(string codec, ParquetPageVersion version)
    {
        using RecordBatch batch = Nested(10);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = version, DataPageRows = 170, Compression = Codec(codec) });
        using ParquetFile file = ParquetFile.Open(bytes);
        RowGroup group = file.Thrift.RowGroups[0];
        int nested = 0;
        for (int c = 0; c < group.Columns.Length; c++)
        {
            int maxRepetition = file.Tree.Leaves[c].MaxRepetition;
            if (maxRepetition == 0) continue;
            nested++;
            ColumnChunk chunk = group.Columns[c];
            ColumnMetaData meta = chunk.MetaData!;
            long start = meta.DictionaryPageOffset ?? meta.DataPageOffset;
            using var pages = new Kaminari.Seseragi.Files.Parquet.Reading.PageReader(bytes.AsMemory((int)start, (int)meta.TotalCompressedSize), meta.Codec, false);
            var walk = pages.WalkNestedPages(maxRepetition)!;
            using (var scratch = new Kaminari.Seseragi.Files.Parquet.Reading.NestedPageWalk.Scratch())
            {
                for (int p = 0; p < walk.PageCount; p++) walk.Count(p, scratch);
            }
            var counted = walk.Pages(group.NumRows)!;
            PageLocation[] index = OffsetIndex.Parse(bytes.AsSpan((int)chunk.OffsetIndexOffset!.Value, chunk.OffsetIndexLength!.Value)).PageLocations;
            Assert.Equal(index.Select(p => p.FirstRowIndex), counted.FirstRows);
            Assert.Equal(index.Select(p => p.Offset - start), counted.Offsets);
            Assert.Equal(index.Select(p => p.CompressedPageSize), counted.Sizes);
            Assert.Null(counted.Continued);
            Assert.Null(walk.Pages(group.NumRows + 1));
        }
        Assert.Equal(2, nested);
    }

    /// <summary>
    /// An optional list of optional integers beside a flat column: the data, and a file of it whose list pages end every
    /// <paramref name="pageEntries"/> entries, inside records (as pyarrow before 23 writes them, without an offset
    /// index), and where the records of <paramref name="breaks"/> start; row <paramref name="longAt"/> holds
    /// <paramref name="longItems"/> items (a record over several pages). With <paramref name="damage"/>, an entry going on
    /// with no record comes first (the first page goes on with a record; the records still the row group's).
    /// </summary>
    private static (RecordBatch Batch, byte[] File) SplitRecords(int seed, int pageEntries, int longAt, int longItems, int[] breaks,
        ParquetEncoding levels = ParquetEncoding.Rle, bool damage = false)
    {
        var random = new Random(seed);
        var lists = new ListArray.Builder(Int32Type.Default);
        var items = (Int32Array.Builder)lists.ValueBuilder;
        var ids = new Int32Array.Builder();
        List<byte> definitions = [], repetitions = [];
        List<int?> values = []; // per entry: its item, if present
        List<int> starts = []; // the entry each record starts at
        for (int i = 0; i < Rows; i++)
        {
            ids.Append(i);
            starts.Add(definitions.Count);
            int kind = i == longAt ? 9 : random.Next(10);
            if (kind == 0)
            {
                lists.AppendNull();
                Entry(0, 0, null);
                continue;
            }
            lists.Append();
            if (kind == 1)
            {
                Entry(0, 1, null);
                continue;
            }
            int n = i == longAt ? longItems : random.Next(1, 6);
            for (int k = 0; k < n; k++)
            {
                if (random.Next(8) == 0)
                {
                    items.AppendNull();
                    Entry(k == 0 ? 0 : 1, 2, null);
                }
                else
                {
                    int v = random.Next();
                    items.Append(v);
                    Entry(k == 0 ? 0 : 1, 3, v);
                }
            }
        }
        if (damage)
        {
            repetitions.Insert(0, 1);
            definitions.Insert(0, 2);
            values.Insert(0, null);
            starts = [.. starts.Select(e => e + 1)];
        }
        SortedSet<int> cuts = [0, .. breaks.Select(b => starts[b])];
        for (int e = pageEntries; e < definitions.Count; e += pageEntries) cuts.Add(e);
        int[] at = [.. cuts, definitions.Count];
        Assert.Contains(at[..^1], e => !starts.Contains(e)); // pages that start inside a record
        var pages = new HandBuiltParquet.DataPage[at.Length - 1];
        for (int p = 0; p < pages.Length; p++)
        {
            var (a, n) = (at[p], at[p + 1] - at[p]);
            pages[p] = new([.. definitions.GetRange(a, n)], [.. repetitions.GetRange(a, n)],
                HandBuiltParquet.Int32s([.. values.GetRange(a, n).Where(v => v is not null).Select(v => v!.Value)]));
        }
        SchemaElement[] schema =
        [
            HandBuiltParquet.Group("schema", 2, repetition: null),
            HandBuiltParquet.Leaf("id", ParquetType.Int32, FieldRepetition.Required),
            HandBuiltParquet.Group("l", 1, FieldRepetition.Optional, ConvertedType.List),
            HandBuiltParquet.Group("list", 1, FieldRepetition.Repeated),
            HandBuiltParquet.Leaf("element", ParquetType.Int32, FieldRepetition.Optional),
        ];
        byte[] file = HandBuiltParquet.Build(schema, Rows,
            new HandBuiltParquet.Column(["id"], ParquetType.Int32, 0, 0, [], [], HandBuiltParquet.Int32s([.. Enumerable.Range(0, Rows)])),
            new HandBuiltParquet.Column(["l", "list", "element"], ParquetType.Int32, 3, 1, pages[0].Definitions, pages[0].Repetitions, pages[0].Values,
                LevelEncoding: levels, MorePages: pages[1..]));
        ListArray l = lists.Build(PooledArrowAllocator.Instance);
        var arrowSchema = new Schema([new Field("id", Int32Type.Default, false), new Field("l", l.Data.DataType, true)], null);
        return (new RecordBatch(arrowSchema, [ids.Build(PooledArrowAllocator.Instance), l], Rows), file);

        void Entry(int repetition, int definition, int? value)
        {
            repetitions.Add((byte)repetition);
            definitions.Add((byte)definition);
            values.Add(value);
        }
    }

    public static TheoryData<int, int, int, int[]> Splits() => new()
    {
        // A record over 4+ pages right before the third slice (row 2000), and a page starting the fourth's first record.
        { 97, 1_999, 300, [3_000] },
        // A record over 3+ pages starting the second slice, ending with its last page (the next starts row 1001).
        { 97, 1_000, 300, [1_001] },
        // Pages of a few entries; a long record last, its pages to the chunk's end.
        { 13, 4_999, 50, [] },
        // Pages of more rows than a slice (several slices start in one page), a slice's first record starting a page.
        { 2_000, 2_500, 3, [4_000] },
    };

    /// <summary>
    /// A list column whose pages end inside records (pyarrow before 23, no offset index) decodes in slices: each from
    /// the page where its first record starts (the end of the record before passed over), on through the pages its last
    /// record goes on in; the rows of the data, in the batches one thread reads.
    /// </summary>
    [Theory]
    [MemberData(nameof(Splits))]
    public async Task Records_Going_On_Over_Pages_Decode_In_Slices(int pageEntries, int longAt, int longItems, int[] breaks)
    {
        var (batch, file) = SplitRecords(1, pageEntries, longAt, longItems, breaks);
        using (batch) Assert.Equal(Read(Write(batch, new ParquetWriteOptions()), Options(1)).Rows, Read(file, Options(1)).Rows);
        Assert.Equal(2 * 5, await SameAsWhole(file, Options(4) with { MergeCoarseSlices = false })); // the flat column's one page in each slice
        Assert.Equal(1 + 5, await SameAsWhole(file)); // its slices as one
        Assert.True(PagesCounted(file, Options(4)) > 2);
    }

    /// <summary>
    /// Rows selected of a list column whose records go on over pages (read whole): skips ending in a record that goes on
    /// in the next page, or right after one, give the rows the data holds.
    /// </summary>
    [Fact]
    public void Rows_Selected_Of_Records_Going_On_Over_Pages_Are_The_Datas()
    {
        var (batch, file) = SplitRecords(5, 97, 1_999, 300, [3_000]);
        byte[] written;
        using (batch) written = Write(batch, new ParquetWriteOptions());
        foreach (var range in ((long, long)[])[(1_999, 10), (2_000, 500), (1_000, 1_500), (2_999, 2), (3_000, 7), (4_990, 10)])
        {
            ParquetReadOptions options = Options(4) with { Rows = RowRanges.Of([range]) };
            Assert.Equal(Read(written, options).Rows, Read(file, options).Rows);
        }
    }

    /// <summary>
    /// Pages whose repetition levels take more than the first operation of their compressed start (levels repeating a
    /// pattern: Snappy and LZ4 copy them) are counted from a second, longer start.
    /// </summary>
    [Theory]
    [InlineData("snappy")]
    [InlineData("lz4raw")]
    public async Task Levels_Past_The_First_Operation_Are_Decompressed_Too(string codec)
    {
        var lists = new ListArray.Builder(Int32Type.Default);
        var items = (Int32Array.Builder)lists.ValueBuilder;
        for (int i = 0; i < Rows; i++)
        {
            lists.Append();
            items.Append(i);
            items.Append(-i);
        }
        ListArray l = lists.Build(PooledArrowAllocator.Instance);
        using var batch = new RecordBatch(new Schema([new Field("l", l.Data.DataType, true)], null), [l], Rows);
        byte[] bytes = Write(batch, new ParquetWriteOptions { PageIndex = false, DataPageRows = 1_000, Compression = Codec(codec), Dictionary = false });
        Assert.Equal(5, await SameAsWhole(bytes));
        Assert.Equal(5, PagesCounted(bytes, Options(4)));
    }

    /// <summary>
    /// Bytes of a list column's pages changed where their levels are (the start of a v2 page; of a v1 page's body,
    /// compressed or not): read on 4 threads, the rows one thread reads, or a <see cref="ParquetFormatException"/> as
    /// one thread fails with; counting the pages never lets another exception out.
    /// </summary>
    [Theory]
    [InlineData("none", ParquetPageVersion.V1)]
    [InlineData("snappy", ParquetPageVersion.V1)]
    [InlineData("gzip", ParquetPageVersion.V1)]
    [InlineData("lz4raw", ParquetPageVersion.V1)]
    [InlineData("zstd", ParquetPageVersion.V1)]
    [InlineData("snappy", ParquetPageVersion.V2)]
    public void Damaged_Levels_Fail_Or_Read_As_One_Thread_Does(string codec, ParquetPageVersion version)
    {
        byte[] bytes;
        using (RecordBatch batch = Nested(11))
            bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = version, PageIndex = false, DataPageRows = 300, Compression = Codec(codec) });
        List<(int At, int Length)> bodies = [];
        using (ParquetFile file = ParquetFile.Open(bytes))
        {
            ColumnMetaData meta = file.Thrift.RowGroups[0].Columns[1].MetaData!; // l.list.element
            long at = meta.DictionaryPageOffset ?? meta.DataPageOffset, end = at + meta.TotalCompressedSize;
            while (at < end)
            {
                PageHeader header = PageHeader.Parse(bytes.AsSpan((int)at), out int length, skipStatistics: true);
                if (header.Type != PageType.DictionaryPage) bodies.Add(((int)at + length, header.CompressedPageSize));
                at += length + header.CompressedPageSize;
            }
        }
        var random = new Random(12);
        int failed = 0;
        for (int round = 0; round < 40; round++)
        {
            byte[] damaged = [.. bytes];
            var (at, length) = bodies[random.Next(bodies.Count)];
            for (int k = random.Next(1, 4); k > 0; k--) damaged[at + random.Next(Math.Min(32, length))] ^= (byte)random.Next(1, 256);
            var (rows, error) = Outcome(damaged, 1);
            var (sliced, slicedError) = Outcome(damaged, 4);
            Assert.Equal(error is null, slicedError is null);
            if (error is null) Assert.Equal(rows, sliced);
            else failed++;
        }
        Assert.True(failed > 0);

        static (List<string>? Rows, ParquetFormatException? Error) Outcome(byte[] bytes, int threads)
        {
            try
            {
                return (Read(bytes, Options(threads)).Rows, null);
            }
            catch (ParquetFormatException e)
            {
                return (null, e);
            }
        }
    }

    /// <summary>
    /// A list column whose pages cannot be counted decodes whole, failing (or not) as one thread does: BIT_PACKED
    /// repetition levels, a first page going on with a record, levels whose length runs past their page.
    /// </summary>
    [Fact]
    public void Nested_Pages_Not_Counted_Decode_Whole()
    {
        var (bitPacked, packed) = SplitRecords(2, 97, 1_999, 300, [], ParquetEncoding.BitPacked);
        bitPacked.Dispose();
        var (expected, _, _) = Read(packed, Options(1));
        var (rows, _, slices) = Read(packed, Options(4));
        Assert.Equal(expected, rows);
        Assert.Equal(0, slices);

        var (continued, first) = SplitRecords(3, 97, 1_999, 300, [], damage: true);
        continued.Dispose();
        Assert.Contains("a record starts with repetition level 1", SameError(first));

        var (damaged, past) = SplitRecords(4, 97, 1_999, 300, []);
        damaged.Dispose();
        using (ParquetFile parquet = ParquetFile.Open(past))
        {
            // The third page of the list chunk: its repetition levels' length past the page.
            ColumnMetaData meta = parquet.Thrift.RowGroups[0].Columns[1].MetaData!;
            long at = meta.DataPageOffset;
            for (int page = 0; page < 2; page++)
            {
                PageHeader header = PageHeader.Parse(past.AsSpan((int)at), out int length, skipStatistics: true);
                at += length + header.CompressedPageSize;
            }
            PageHeader.Parse(past.AsSpan((int)at), out int headerLength, skipStatistics: true);
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(past.AsSpan((int)at + headerLength), 1 << 20);
        }
        Assert.Contains("run past the page", SameError(past));

        // The error of one thread, and of four (whole: no slices).
        static string SameError(byte[] bytes)
        {
            string Error(int threads, out int slices)
            {
                using ParquetFile file = ParquetFile.Open(bytes);
                using ParquetReader reader = file.OpenReader(Options(threads));
                string message = Assert.ThrowsAny<ParquetFormatException>(() =>
                {
                    foreach (RecordBatch b in reader.ReadBatches()) b.Dispose();
                }).Message;
                slices = reader.SlicesDecoded;
                return message;
            }
            string whole = Error(1, out _);
            Assert.Equal(whole, Error(4, out int slices));
            Assert.Equal(0, slices);
            return whole;
        }
    }

    /// <summary>
    /// A column's slices that start in one page (a page of a slice's rows or more) decode as one, reading their pages
    /// once: a column of 2,500-row pages beside one of 300-row pages, 5 slices of 1,000 rows: the first decodes runs of
    /// slices 0-2 and 3-4 (3 pages read, not 6), the second 5 slices (20 pages: 3 slices start inside a page).
    /// </summary>
    [Fact]
    public async Task Slices_Starting_In_One_Page_Decode_As_One()
    {
        SchemaElement[] schema =
        [
            HandBuiltParquet.Group("schema", 2, repetition: null),
            HandBuiltParquet.Leaf("a", ParquetType.Int32, FieldRepetition.Optional),
            HandBuiltParquet.Leaf("b", ParquetType.Int32, FieldRepetition.Optional),
        ];
        byte[] bytes = HandBuiltParquet.Build(schema, Rows, Pages("a", 2_500), Pages("b", 300));
        Assert.Equal(2 + 5, await SameAsWhole(bytes));
        Assert.Equal(3 + 20, PagesRead(Options(4)));
        Assert.Equal(2 * 5, await SameAsWhole(bytes, Options(4) with { MergeCoarseSlices = false }));
        Assert.Equal(6 + 20, PagesRead(Options(4) with { MergeCoarseSlices = false }));

        // A column of all valid values 0, 1, ... in pages of so many rows.
        static HandBuiltParquet.Column Pages(string name, int rows)
        {
            HandBuiltParquet.DataPage[] pages = [.. Enumerable.Range(0, (Rows + rows - 1) / rows).Select(p =>
            {
                int first = p * rows, n = Math.Min(rows, Rows - first);
                return new HandBuiltParquet.DataPage([.. Enumerable.Repeat((byte)1, n)], [], HandBuiltParquet.Int32s([.. Enumerable.Range(first, n)]));
            })];
            return new HandBuiltParquet.Column([name], ParquetType.Int32, 1, 0, pages[0].Definitions, [], pages[0].Values, MorePages: pages[1..]);
        }

        int PagesRead(ParquetReadOptions options)
        {
            using ParquetFile file = ParquetFile.Open(bytes);
            using ParquetReader reader = file.OpenReader(options);
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            return reader.PagesRead;
        }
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
            using var reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 1, SliceTarget = 1, MergeCoarseSlices = false });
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
            using var reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 1, SliceTarget = 1, MergeCoarseSlices = false });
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
    /// column's offset index, never asked for by a full read, is not fetched for slices: its pages are counted from
    /// their levels in the chunks fetched.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void From_A_Store_Slices_Make_No_Request_Of_Their_Own(bool nested)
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
        Assert.True(slices > 0);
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
