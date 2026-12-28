using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Rows read from the last to the first (<see cref="ParquetReadOptions.FromEnd"/>): those of the whole read, turned round. The
/// columns of a whole row group are written so by their decode where their kind can be, once, and the others turned
/// batch by batch; so are columns masked after their decode. An order verified is looked at backwards.
/// </summary>
public sealed class ParquetFromEndTests
{
    private const int Rows = 5_000;

    private static byte[] Write(RecordBatch batch, ParquetWriteOptions options)
    {
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, batch.Schema, [batch], options with { LeaveOpen = true });
        return stream.ToArray();
    }

    private static (List<string> Rows, int Written, int Slices) Read(byte[] bytes, ParquetReadOptions options)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using ParquetReader reader = file.OpenReader(options);
        List<string> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows.AddRange(ArrowRender.Rows(batch));
        }
        return (rows, reader.DecodesFromEnd, reader.SlicesDecoded);
    }

    private static async Task<List<string>> ReadAsync(byte[] bytes, ParquetReadOptions options)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using ParquetReader reader = file.OpenReader(options);
        List<string> rows = [];
        await foreach (RecordBatch batch in reader.ReadBatchesAsync())
        {
            using (batch) rows.AddRange(ArrowRender.Rows(batch));
        }
        return rows;
    }

    /// <summary>The file read from the end on one thread and on four gives the rows read forward, turned round; returns the decodes that wrote them so, and the slices.</summary>
    private static async Task<(int Written, int Slices)> TurnedRound(byte[] bytes, ParquetReadOptions options)
    {
        var (expected, none, _) = Read(bytes, options with { MaxDegreeOfParallelism = 1 });
        Assert.Equal(0, none);
        expected.Reverse();
        options = options with { FromEnd = true };
        var (alone, _, _) = Read(bytes, options with { MaxDegreeOfParallelism = 1 });
        Assert.Equal(expected, alone);
        var (rows, written, slices) = Read(bytes, options with { MaxDegreeOfParallelism = 4 });
        Assert.Equal(expected, rows);
        Assert.Equal(expected, await ReadAsync(bytes, options with { MaxDegreeOfParallelism = 4 }));
        return (written, slices);
    }

    /// <summary>
    /// Every kind of flat column with nulls, over codecs, page versions, dictionaries that fill up, pages that end within batches and
    /// batches that end within pages, whole and in slices.
    /// </summary>
    [Theory]
    [InlineData("none", ParquetPageVersion.V1, true, 20_000)]
    [InlineData("none", ParquetPageVersion.V2, false, 300)]
    [InlineData("snappy", ParquetPageVersion.V1, false, 20_000)]
    [InlineData("snappy", ParquetPageVersion.V2, true, 700)]
    public async Task FlatColumns_OfEveryKind(string codec, ParquetPageVersion version, bool dictionary, int pageRows)
    {
        using RecordBatch batch = ParquetWriteData.Wide(7, Rows);
        byte[] bytes = Write(batch, new ParquetWriteOptions
        {
            Compression = codec == "none" ? NoCompression.Instance : SnappyCompression.Instance, DataPageVersion = version, DataPageRows = pageRows,
            Dictionary = dictionary, DictionaryPageBytes = 2_000, RowGroupRows = 4_600,
        });
        foreach (ParquetReadOptions options in (ParquetReadOptions[])[new(), new() { BatchSize = 4_500 }, new() { BatchSize = 250, SliceTarget = 1_000 }, new() { LevelsAsBits = false }, new() { ViewTypes = false }])
        {
            var (written, slices) = await TurnedRound(bytes, options);
            Assert.True(written > 2 * 25, $"{written} decodes wrote their rows from the end");
            Assert.Equal(options.BatchSize == 250, slices > 0);
        }
    }

    /// <summary>Which kinds are written from the end: those whose values lie in slots of one width. The others are turned.</summary>
    [Fact]
    public void ValuesInSlotsOfOneWidth_AreWrittenFromTheEnd()
    {
        using RecordBatch batch = ParquetWriteData.Wide(8, 100);
        byte[] bytes = Write(batch, new ParquetWriteOptions());
        string[] turned = [.. batch.Schema.FieldsList.Select(static f => f.Name).Where(name => Read(bytes, new() { Columns = [name], FromEnd = true }).Written == 0)];
        Assert.Equal(["b", "dict_str", "nul"], turned);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task NestedColumns_AreTurned(int seed)
    {
        var (batch, _) = ParquetNestedData.Batch(seed, 1_500);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageRows = 400, RowGroupRows = 1_200 });
        await TurnedRound(bytes, new() { BatchSize = 250, SliceTarget = 500 });
        await TurnedRound(bytes, new());
    }

    /// <summary>Strings written past the caches (several row groups on several threads), short and long, with nulls and without.</summary>
    [Fact]
    public async Task Strings_OfSeveralRowGroups()
    {
        var random = new Random(5);
        string[] values = [.. Enumerable.Range(0, Rows).Select(i => $"{i}" + new string((char)('a' + i % 26), random.Next(10) == 0 ? random.Next(20_000) : random.Next(30)))];
        IArrowArray[] columns = [new StringArray.Builder().AppendRange(values).Build(), new StringArray.Builder().AppendRange(values.Select((v, i) => i % 3 == 1 ? null : v)).Build()];
        var schema = new Schema([.. columns.Select((c, i) => new Field($"s{i}", c.Data.DataType, true))], null);
        byte[] bytes = Write(new RecordBatch(schema, columns, Rows), new ParquetWriteOptions { Dictionary = false, RowGroupRows = 2_500, DataPageBytes = 1 << 26 });
        using (ParquetFile file = ParquetFile.Open(bytes))
        using (ParquetReader reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 4, FromEnd = true }))
        {
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            Assert.Equal((4, 4), reader.Decodes);
            Assert.Equal(4, reader.DecodesFromEnd);
        }
        await TurnedRound(bytes, new());
    }

    private static ScalarExpr Below(string column, int value) => ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(LiteralValue.NewInt64(value)));

    /// <summary>Keeps the rows whose number (an Int64 column) is no multiple of three.</summary>
    private sealed class NoThirds(string column) : IRowTest
    {
        public IReadOnlyList<string> Columns => [column];

        public IReadOnlyList<IArrowType> Types => [Int64Type.Default];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
        {
            var numbers = (Int64Array)columns[0];
            for (int i = 0; i < length; i++)
            {
                if (numbers.GetValue(i) % 3 == 0) keep[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }

    /// <summary>
    /// Rows left out by a filter that keeps nearly all, some, few or runs of them, by a test of rows, and by the rows asked for, the other columns read
    /// each way there is, with their numbers: columns that hold the rows kept alone are written from the end, those masked first are turned.
    /// </summary>
    [Theory]
    [InlineData(300, 60_000)]
    [InlineData(20_000, 900)]
    public async Task RowsLeftOut(int pageRows, int batchSize)
    {
        const int rows = 6_000;
        using RecordBatch wide = ParquetWriteData.Wide(9, rows);
        var random = new Random(3);
        string[] few = ["i32", "f64", "dec15", "vstr", "str", "fsb", "b", "dict_str"];
        var schema = new Schema([new Field("sel", Int64Type.Default, false), new Field("run", Int64Type.Default, false), new Field("id", Int64Type.Default, false), .. few.Select(wide.Schema.GetFieldByName)], null);
        IArrowArray Numbers(Func<int, long> of) => new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(of)).Build();
        byte[] bytes = Write(new RecordBatch(schema, [Numbers(_ => random.Next(1_000)), Numbers(static i => i / 70 % 10), Numbers(static i => i), .. few.Select(n => wide.Column(n))], rows),
            new ParquetWriteOptions { DataPageRows = pageRows, RowGroupRows = 5_000 });
        ParquetReadOptions all = new() { BatchSize = batchSize, FilterRows = true, Columns = ["id", .. few] };
        int written = 0;
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (ScalarExpr filter in (ScalarExpr[])[Below("sel", 960), Below("sel", 400), Below("sel", 5), Below("run", 4), Below("id", 5_300), Below("i32", 0), ScalarExpr.NewUnary(UnaryOp.IsNull, ScalarExpr.NewColumn("str"))])
                written += (await TurnedRound(bytes, all with { LateMaterialization = mode, Filter = filter })).Written;
            ParquetReadOptions tested = all with { LateMaterialization = mode, Filter = Below("sel", 700), RowTests = [new NoThirds("id")], RowIndexColumn = "n" };
            await TurnedRound(bytes, tested);
            await TurnedRound(bytes, tested with { Filter = null });
            await TurnedRound(bytes, tested with { Rows = RowRanges.FromIndices([.. Enumerable.Range(0, rows).Where(static i => i % 5 != 1).Select(static i => (long)i)]) });
            await TurnedRound(bytes, tested with { Rows = RowRanges.Of([(3, 40), (900, 1_100), (4_990, 300)]) });
        }
        Assert.True(written > 0);
        // Without a filter: some rows, and all with their numbers, are written from the end too.
        foreach (RowRanges? some in (RowRanges?[])[null, RowRanges.Of([(3, 40), (900, 1_100), (4_990, 300)]), RowRanges.FromIndices([.. Enumerable.Range(0, rows).Where(static i => i % 5 != 1).Select(static i => (long)i)])])
            Assert.True((await TurnedRound(bytes, all with { Rows = some, RowIndexColumn = "n" })).Written > 0);
        List<string> last = Read(bytes, all).Rows;
        last.Reverse();
        Assert.Equal(last.Take(1_250), Read(bytes, all with { FromEnd = true, MaxRows = 1_250 }).Rows);
    }

    /// <summary>A filter that keeps most rows: the columns it does not read are written from the end, one decode each.</summary>
    [Fact]
    public void ColumnsReadBehindAFilter_AreWrittenFromTheEnd()
    {
        using RecordBatch batch = ParquetWriteData.Wide(12, 1_000);
        byte[] bytes = Write(batch, new ParquetWriteOptions());
        ParquetReadOptions options = new() { Columns = ["i64", "f64", "str"], Filter = ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn("i64")), FilterRows = true, FromEnd = true };
        Assert.Equal(2, Read(bytes, options with { LateMaterialization = LateMaterialization.Masked }).Written);
        Assert.Equal(2, Read(bytes, options with { LateMaterialization = LateMaterialization.Sparse }).Written);
        Assert.Equal(0, Read(bytes, options with { LateMaterialization = LateMaterialization.Dense }).Written);
    }

    /// <summary>
    /// An order verified is the file's, whichever way its rows come: one that holds gives them, by one key or two, up or down, with nulls and ties; one row
    /// out of place, within a batch or first of one, fails the read with the words a forward read has.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task TheOrderVerified_IsTheFiles(bool descending, bool nullsFirst)
    {
        const int rows = 1_000;
        long?[] keys = [.. Enumerable.Range(0, rows).Select(i => i is < 20 or >= 980 && i < 20 == nullsFirst ? null : (long?)(descending ? 1_000 - (i + 2) / 4 : (i + 2) / 4))]; // the rows put out of place below tie with those before them
        byte[] Sorted(int at, long? key, long second)
        {
            var first = new Int64Array.Builder();
            for (int i = 0; i < rows; i++)
            {
                if ((i == at ? key : keys[i]) is long k) first.Append(k);
                else first.AppendNull();
            }
            return Write(new RecordBatch(new Schema([new Field("a", Int64Type.Default, true), new Field("b", Int64Type.Default, false)], null),
                [first.Build(), new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => i == at ? second : i)).Build()], rows),
                new ParquetWriteOptions { RowGroupRows = 700, SortingColumns = [new ParquetSortingColumn("a", descending, nullsFirst), new ParquetSortingColumn("b")] });
        }
        foreach (ParquetReadOptions options in (ParquetReadOptions[])[new(), new() { BatchSize = 100 }, new() { BatchSize = 100, Columns = ["b"] }])
        {
            ParquetReadOptions verified = options with { VerifySortingColumns = true };
            byte[] holds = Sorted(-1, null, 0);
            Assert.True((await TurnedRound(holds, verified)).Written > 0);
            await TurnedRound(holds, verified with { Filter = ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn("a")), FilterRows = true });
            await TurnedRound(holds, verified with { Rows = RowRanges.FromIndices([.. Enumerable.Range(0, rows).Where(static i => i % 3 != 1).Select(static i => (long)i)]) });
            // (Row 700 is the first of its row group; 300 the first of a batch, 301 the second.)
            foreach (int at in (int[])[299, 300, 301, 555, 800])
            {
                foreach (byte[] broken in (byte[][])[Sorted(at, keys[at], -1), Sorted(at, descending ? 5_000 : -5_000, at)])
                {
                    foreach (ParquetReadOptions read in (ParquetReadOptions[])[verified, verified with { Filter = Below("b", 950), FilterRows = true }])
                    {
                        string forward = Assert.Throws<ParquetFormatException>(() => Read(broken, read)).Message;
                        Assert.Contains($"Row {at % 700} of row group", forward);
                        Assert.Equal(forward, Assert.Throws<ParquetFormatException>(() => Read(broken, read with { FromEnd = true })).Message);
                    }
                }
            }
        }
    }

    /// <summary>A long page is taken some thousand rows at a time: the rows are those of batches shorter than that, forward too.</summary>
    [Theory]
    [InlineData(ParquetPageVersion.V1, true)]
    [InlineData(ParquetPageVersion.V2, false)]
    public async Task LongPages_AreTakenInRuns(ParquetPageVersion version, bool dictionary)
    {
        using RecordBatch batch = ParquetWriteData.Wide(11, 9_000);
        byte[] bytes = Write(batch, new ParquetWriteOptions { DataPageVersion = version, Dictionary = dictionary });
        List<string> expected = Read(bytes, new() { BatchSize = 1_000 }).Rows;
        Assert.Equal(expected, Read(bytes, new()).Rows);
        // Rows a filter leaves out, picked from each run by the run's own bits.
        ParquetReadOptions some = new() { Filter = ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn("i64")), FilterRows = true };
        Assert.Equal(Read(bytes, some with { BatchSize = 1_000 }).Rows, Read(bytes, some).Rows);
        await TurnedRound(bytes, new());
    }

    /// <summary>A damaged file fails from the end where it fails forward, else gives the same rows: nothing is left unwritten.</summary>
    [Fact]
    public void DamagedFiles_FailAsTheyDoForward()
    {
        using RecordBatch batch = ParquetWriteData.Wide(10, 300);
        byte[] whole = Write(batch, new ParquetWriteOptions { Compression = NoCompression.Instance, DataPageRows = 120 });
        var random = new Random(17);
        int failed = 0, read = 0;
        for (int round = 0; round < 400; round++)
        {
            byte[] bytes = [.. whole];
            // (Of the pages more than of the footer: a footer damaged mostly does not open.)
            bytes[random.Next(4, bytes.Length)] ^= (byte)(1 << random.Next(8));
            List<string>? forward = Tried(bytes, new() { MaxDegreeOfParallelism = 1 }), back = Tried(bytes, new() { MaxDegreeOfParallelism = 1, FromEnd = true });
            back?.Reverse();
            Assert.Equal(forward, back);
            if (forward is null) failed++;
            else read++;
        }
        Assert.True(failed > 20 && read > 20, $"{failed} failed, {read} read");

        static List<string>? Tried(byte[] bytes, ParquetReadOptions options)
        {
            try
            {
                return Read(bytes, options).Rows;
            }
            catch (Exception e) when (e is ParquetFormatException or NotSupportedException or ArgumentException)
            {
                return null;
            }
        }
    }
}
