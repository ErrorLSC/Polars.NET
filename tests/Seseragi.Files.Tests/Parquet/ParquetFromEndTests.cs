using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Rows read from the last to the first (<see cref="ParquetReadOptions.FromEnd"/>): those of the whole read, turned round. The
/// columns of a whole row group are written so by their decode where their kind can be, once, and the others turned
/// batch by batch; rows looked at in the file's order (a filter, an order checked, some of them left out) are turned afterwards.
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
        Assert.Equal(["b", "fsb", "dict_str", "nul"], turned);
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

    /// <summary>Rows a filter or a number of rows leaves out, and those whose numbers are asked for, are turned after they were looked at in the file's order.</summary>
    [Fact]
    public async Task RowsLookedAt_InTheFilesOrder_AreTurnedAfterwards()
    {
        using RecordBatch batch = ParquetWriteData.Wide(9, 1_000);
        byte[] bytes = Write(batch, new ParquetWriteOptions { RowGroupRows = 400, DataPageRows = 150 });
        ScalarExpr filter = ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn("i64"));
        ParquetReadOptions some = new() { Columns = ["i32", "str", "req_i64"] };
        Assert.Equal(0, (await TurnedRound(bytes, some with { Filter = filter, FilterRows = true })).Written);
        Assert.Equal(0, (await TurnedRound(bytes, some with { RowIndexColumn = "n" })).Written);
        // An order checked is the file's: one that holds gives the rows turned, one that does not fails.
        byte[] Sorted(bool holds) => Write(new RecordBatch(new Schema([new Field("id", Int64Type.Default, false)], null),
            [new Int64Array.Builder().AppendRange(Enumerable.Range(0, 1_000).Select(i => (long)(holds || i != 700 ? i : 0))).Build()], 1_000),
            new ParquetWriteOptions { RowGroupRows = 400, SortingColumns = [new ParquetSortingColumn("id")] });
        Assert.Equal(0, (await TurnedRound(Sorted(true), new() { VerifySortingColumns = true })).Written);
        Assert.Throws<ParquetFormatException>(() => Read(Sorted(false), new() { VerifySortingColumns = true, FromEnd = true }));
        // The last rows: a row group whole, written from the end, and the end of the one before it.
        List<string> all = Read(bytes, some).Rows;
        all.Reverse();
        var (last, written, _) = Read(bytes, some with { FromEnd = true, MaxRows = 250 });
        Assert.Equal(all.Take(250), last);
        Assert.Equal(3, written);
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
