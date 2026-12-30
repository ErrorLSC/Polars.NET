using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="ParquetWriter"/> writing a batch's segments in runs, each column its segments in turn (the caller owning
/// the batches, more than one thread): the row group's bytes are bounded before a run (the bound holds after every
/// segment, whatever the columns and options), so the file is the one a single thread writes, checking after every
/// segment, whenever the pages are compressed; a failing run reports what one thread would meet first.
/// </summary>
public sealed class ParquetWriterRunTests
{
    private static readonly string[] AllLayouts =
        ["wide", "wide_zstd_v2_small_pages", "wide_gzip_no_dictionary", "wide_encodings", "wide_lz4", "wide_brotli", "wide_encrypted", "lists", "nested", "nested_small_pages"];

    public static TheoryData<string> Layouts() => [.. AllLayouts];

    /// <summary>The layouts written the same way twice (sealed pages take random nonces).</summary>
    public static TheoryData<string> RepeatableLayouts() => [.. AllLayouts.Where(static layout => layout != "wide_encrypted")];

    /// <summary>Whether every column of a layout is measured (its leaf slots a range of rows: no list view, run-end encoding or dictionary of nested values).</summary>
    private static bool Measured(string layout) => !layout.StartsWith("nested", StringComparison.Ordinal);

    /// <summary>A batch and the options of a layout: rows of every type, or nested columns of every layout.</summary>
    private static (RecordBatch Batch, ParquetWriteOptions Options) Layout(string layout, int rows) => layout switch
    {
        "wide" => (ParquetWriteData.Wide(81, rows), new ParquetWriteOptions()),
        "wide_zstd_v2_small_pages" => (ParquetWriteData.Wide(82, rows),
            new ParquetWriteOptions { Compression = new ZstandardCompression(), DataPageVersion = ParquetPageVersion.V2, DataPageRows = 300, DataPageBytes = 8000 }),
        "wide_gzip_no_dictionary" => (ParquetWriteData.Wide(83, rows), new ParquetWriteOptions { Compression = new GzipCompression(), Dictionary = false }),
        "wide_encodings" => (ParquetWriteData.Wide(84, rows), new ParquetWriteOptions
        {
            Compression = NoCompression.Instance,
            DictionaryPageBytes = 4096, // full early: pages after it plain
            Columns = new Dictionary<string, ParquetColumnOptions>
            {
                ["i64"] = new() { Encoding = ParquetValueEncoding.DeltaBinaryPacked },
                ["str"] = new() { Encoding = ParquetValueEncoding.DeltaByteArray },
                ["lbin"] = new() { Encoding = ParquetValueEncoding.DeltaLengthByteArray },
                ["f64"] = new() { Encoding = ParquetValueEncoding.ByteStreamSplit, Dictionary = false },
                ["b"] = new() { Encoding = ParquetValueEncoding.Rle },
            },
        }),
        "wide_lz4" => (ParquetWriteData.Wide(85, rows), new ParquetWriteOptions { Compression = Lz4RawCompression.Instance, DataPageRows = 2000 }),
        "wide_brotli" => (ParquetWriteData.Wide(86, rows), new ParquetWriteOptions { Compression = new BrotliCompression(1), DataPageBytes = 30_000 }),
        // Sealed pages (modules: headers and bodies grow), small ones, many.
        "wide_encrypted" => (ParquetWriteData.Wide(90, rows),
            new ParquetWriteOptions { Encryption = new ParquetEncryptionOptions("0123456789012345"u8.ToArray()), DataPageRows = 500 }),
        "lists" => (Lists(87, rows), new ParquetWriteOptions { DataPageRows = 2500 }),
        "nested" => (ParquetNestedData.Batch(88, rows).Batch, new ParquetWriteOptions()),
        _ => (ParquetNestedData.Batch(89, rows).Batch, new ParquetWriteOptions { DataPageRows = 200, DataPageBytes = 4000, Compression = new ZstandardCompression() }),
    };

    /// <summary>Nested columns whose leaves are ranges of rows: lists of every contiguous layout, a struct, a map, nested lists, a dictionary leaf.</summary>
    private static RecordBatch Lists(int seed, int rows)
    {
        var random = new Random(seed);
        static Field Item(IArrowType type) => new("item", type, true);
        IArrowType[] types =
        [
            new ListType(Item(Int32Type.Default)),
            new LargeListType(Item(StringType.Default)),
            new FixedSizeListType(Item(Int64Type.Default), 3),
            new StructType([new Field("a", new ListType(Item(StringViewType.Default)), true), new Field("b", Int32Type.Default, true)]),
            new MapType(new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true), false),
            new ListType(Item(new DictionaryType(Int32Type.Default, StringType.Default, false))),
            new ListType(Item(new ListType(Item(BooleanType.Default)))),
        ];
        ParquetNestedData.Column[] columns = [.. types.Select((type, c) => ParquetNestedData.Build(random, $"c{c}", type, true, rows))];
        // And long lists of values that do not compress (up to 60 items a row, some rows null): many leaf slots a row.
        bool[] valid = [.. Enumerable.Range(0, rows).Select(_ => random.Next(10) != 0)];
        int[] offsets = new int[rows + 1];
        for (int i = 0; i < rows; i++) offsets[i + 1] = offsets[i] + (valid[i] ? random.Next(61) : 0);
        IArrowArray items = Fixed(Int64Type.Default, [.. Enumerable.Range(0, offsets[rows]).Select(_ => (long?)random.NextInt64())]);
        var longType = new ListType(new Field("item", Int64Type.Default, false));
        // And long views of random bytes (100 to 400): their bytes far above what a value adds otherwise.
        var views = new BinaryViewArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (random.Next(10) == 0)
            {
                views.AppendNull();
                continue;
            }
            byte[] value = new byte[random.Next(100, 401)];
            random.NextBytes(value);
            views.Append((ReadOnlySpan<byte>)value);
        }
        return new RecordBatch(new Apache.Arrow.Schema([.. columns.Select(c => c.Field), new Field("long", longType, true), new Field("views", BinaryViewType.Default, true)], null),
            [.. columns.Select(c => c.Array), List(longType, offsets, items, valid), views.Build()], rows);
    }

    [Theory]
    [MemberData(nameof(Layouts))]
    public void TheGrowthBound_HoldsAfterEverySegment(string layout)
    {
        // Batches of several segments each, one of them a slice (an offset of its own), on one thread (a check after
        // every segment) and on several (after every run).
        (RecordBatch batch, ParquetWriteOptions options) = Layout(layout, 40_000);
        RecordBatch[] batches = [batch.Slice(0, 33_000), batch.Slice(33_000, batch.Length - 33_000)];
        foreach (int threads in (int[])[1, 8])
        {
            List<(int Column, long Bound, long Bytes)> checks = [];
            using (var writer = ParquetWriter.Create(new MemoryStream(), batch.Schema, options with { MaxDegreeOfParallelism = threads }))
            {
                writer.GrowthProbe = (column, bound, bytes) => checks.Add((column, bound, bytes));
                foreach (RecordBatch b in batches) writer.Write(b);
                writer.Complete();
            }
            if (Measured(layout)) Assert.NotEmpty(checks);
            foreach (var (column, bound, bytes) in checks)
                Assert.True(bytes <= bound, $"{layout}, {threads} threads: leaf column #{column}'s bytes grew to {bytes}, past their bound {bound}");
        }
    }

    [Theory]
    [InlineData("lists")]
    [InlineData("nested")]
    [InlineData("nested_small_pages")]
    public void TheMeasure_CoversWhatTheShredderEmits(string layout)
    {
        // Random ranges of rows of nested columns (structs and lists sliced at every depth): the leaf's slots and the
        // levels measured are at least the values and levels the shredder emits for those rows.
        (RecordBatch batch, ParquetWriteOptions options) = Layout(layout, 3000);
        var (_, plans) = WriteSchema.Plan(batch.Schema, options);
        var random = new Random(90);
        int measured = 0;
        foreach (ColumnPlan plan in plans)
        {
            if (plan.Steps is null) continue;
            var growth = new ColumnGrowth(plan.Steps, plainWidth: 8);
            using var shredder = new Shredder(plan.Steps);
            IArrowArray column = batch.Column(plan.Field);
            for (int k = 0; k < 40; k++)
            {
                int offset = random.Next(column.Length), count = random.Next(1, column.Length - offset + 1);
                if (!growth.Measure(column, offset, count, out long values, out long levels, out _)) break;
                shredder.Shred(column, offset, count);
                Assert.True(values >= shredder.Values && levels >= shredder.Levels,
                    $"{string.Join('.', plan.Path)}, rows {offset} .. +{count}: measured {values} values, {levels} levels; shredded {shredder.Values}, {shredder.Levels}");
                measured++;
            }
        }
        Assert.True(measured > 0);
    }

    [Fact]
    public void AStructSlice_IsMeasuredFromItsOffset()
    {
        // A struct of a list, sliced where its lists start to hold items (none in the 1000 rows before, 50 each from
        // there): the slice's rows are those of the struct's offset on, as the shredder takes them.
        var listType = new ListType(new Field("item", Int64Type.Default, false));
        int[] offsets = [.. Enumerable.Range(0, 2001).Select(i => Math.Max(0, i - 1000) * 50)];
        IArrowArray items = Fixed(Int64Type.Default, [.. Enumerable.Range(0, offsets[^1]).Select(i => (long?)i)]);
        bool[] valid = [.. Enumerable.Repeat(true, 2000)];
        var structType = new StructType([new Field("l", listType, true)]);
        IArrowArray whole = Struct(structType, [List(listType, offsets, items, valid)], valid);
        RecordBatch batch = Batch(("s", ((Apache.Arrow.Array)whole).Slice(1000, 1000), true));
        var (_, plans) = WriteSchema.Plan(batch.Schema, new ParquetWriteOptions());
        var growth = new ColumnGrowth(plans[0].Steps, plainWidth: 8);
        Assert.True(growth.Measure(batch.Column(0), 0, 10, out long values, out long levels, out long plain));
        using var shredder = new Shredder(plans[0].Steps!);
        shredder.Shred(batch.Column(0), 0, 10);
        Assert.Equal(500, shredder.Values);
        Assert.Equal(500, values);
        Assert.True(levels >= shredder.Levels);
        Assert.Equal(8 * 500, plain);
    }

    [Theory]
    [MemberData(nameof(RepeatableLayouts))]
    public void RunsOfSegments_WriteTheFileOfOneThread_WheneverPagesAreCompressed(string layout)
    {
        // Row groups that fill up by their bytes within a batch, mid-run; batches of several segments.
        (RecordBatch batch, ParquetWriteOptions options) = Layout(layout, 50_000);
        RecordBatch[] batches = [batch.Slice(0, 40_000), batch.Slice(40_000, batch.Length - 40_000)];
        foreach (long groupBytes in (long[])[300_000, options.RowGroupBytes])
        {
            ParquetWriteOptions sized = options with { RowGroupBytes = groupBytes };
            (byte[] one, _, int alone) = Written(batches, batch.Schema, sized with { MaxDegreeOfParallelism = 1 });
            Assert.Equal(0, alone);
            using (var file = ParquetFile.Open(new MemoryStream(one)))
                if (groupBytes < options.RowGroupBytes) Assert.True(file.Metadata.RowGroups.Count > 2, $"{layout}: {file.Metadata.RowGroups.Count} row groups");
            // Thread counts below and above the columns', the pages compressed by helpers, never by one, or at once.
            foreach (var (threads, timing) in ((int, ParquetPageTiming)[])[(2, ParquetPageTiming.Pooled), (3, ParquetPageTiming.AtDrain),
                (16, ParquetPageTiming.Pooled), (16, ParquetPageTiming.AtOnce)])
            {
                (byte[] many, int runs, int pages) = Written(batches, batch.Schema, sized with { MaxDegreeOfParallelism = threads, PageTiming = timing });
                Assert.True(one.AsSpan().SequenceEqual(many), $"{layout}, {groupBytes} bytes a row group, {threads} threads, {timing}: another file ({many.Length} bytes against {one.Length})");
                // Pages go through the page group but when compressed at once.
                Assert.True(timing == ParquetPageTiming.AtOnce ? pages == 0 : pages > 0, $"{layout}, {threads} threads, {timing}: {pages} pages queued");
                if (groupBytes == options.RowGroupBytes && Measured(layout)) Assert.True(runs > 0, $"{layout}, {threads} threads: no run of segments side by side");
            }
        }
    }

    private static (byte[] File, int Runs, int Pages) Written(IEnumerable<RecordBatch> batches, Apache.Arrow.Schema schema, ParquetWriteOptions options,
        BatchOwnership ownership = BatchOwnership.Caller)
    {
        using var stream = new MemoryStream();
        int runs, pages;
        using (var writer = ParquetWriter.Create(stream, schema, options, leaveOpen: true, ownership: ownership))
        {
            foreach (RecordBatch batch in batches) writer.Write(batch);
            writer.Complete();
            (runs, pages) = (writer.RunsSideBySide, writer.PagesQueued);
        }
        return (stream.ToArray(), runs, pages);
    }

    [Theory]
    [InlineData(1, BatchOwnership.Caller)]
    [InlineData(4, BatchOwnership.Caller)]
    [InlineData(4, BatchOwnership.Writer)]
    public void RowGroups_HoldTheDefaultRows_UnlessSet(int threads, BatchOwnership ownership)
    {
        // 250 000 rows in batches of 100 000: row groups of 122 880 rows (as the engine's sink cuts them), the last one
        // the rest, on one thread or several, whoever owns the batches.
        const int rows = 250_000, part = 100_000;
        RecordBatch[] parts = [.. Enumerable.Range(0, (rows + part - 1) / part).Select(p =>
            Batch(("id", Fixed(Int64Type.Default, [.. Enumerable.Range(p * part, Math.Min(part, rows - p * part)).Select(static i => (long?)i)]), true)))];
        byte[] file = Written(parts, parts[0].Schema, new ParquetWriteOptions { MaxDegreeOfParallelism = threads }, ownership: ownership).File;
        using ParquetFile parquet = ParquetFile.Open(file);
        long[] expected = [122_880, 122_880, 4_240];
        Assert.Equal(expected, parquet.Metadata.Thrift!.RowGroups.Select(static group => group.NumRows));
    }

    [Fact]
    public void TheSlowestColumns_StartFirst_AsTheirTimesGo()
    {
        // Five columns whose times a row the test sets (a write's ticks are its rows' times): index order until
        // measured, then the slowest first (the same times in column order); a column slowed down leads after a write
        // (half the old time, half the new: a long run does not outweigh a short write). A run of segments and a write
        // of one segment alike. The file is the one a thread writes in column order.
        const int rows = 40_000;
        RecordBatch batch = Batch([.. Enumerable.Range(0, 5).Select(c =>
            ($"c{c}", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)(i * (c + 1)))]), true))]);
        var options = new ParquetWriteOptions { MaxDegreeOfParallelism = 2 };
        using var one = new MemoryStream();
        using (var writer = ParquetWriter.Create(one, batch.Schema, options with { MaxDegreeOfParallelism = 1 }, leaveOpen: true))
        {
            foreach (RecordBatch part in Parts()) writer.Write(part);
            writer.Complete();
        }
        long[] weights = [1, 2, 2, 50, 4];
        var gate = new Lock();
        var started = new int[5]; // by place in the start order, the column that started there
        int rowsWritten = 0;
        using var many = new MemoryStream();
        using (var writer = ParquetWriter.Create(many, batch.Schema, options, leaveOpen: true))
        {
            writer.ColumnRan = (place, column, ticks) =>
            {
                lock (gate) started[place] = column;
                return weights[column] * rowsWritten * 1000L;
            };
            RecordBatch[] parts = Parts();
            Assert.Equal([0, 1, 2, 3, 4], writer.StartOrder);
            Write(writer, parts[0]); // a run of segments
            Assert.Equal(1, writer.RunsSideBySide);
            Assert.Equal([0, 1, 2, 3, 4], started);
            Assert.Equal([3, 4, 1, 2, 0], writer.StartOrder);
            Write(writer, parts[1]); // one segment
            Assert.Equal(1, writer.RunsSideBySide);
            Assert.Equal([3, 4, 1, 2, 0], started);
            weights = [200, 2, 2, 1, 4];
            Write(writer, parts[2]);
            Assert.Equal([3, 4, 1, 2, 0], started);
            Assert.Equal([0, 3, 4, 1, 2], writer.StartOrder);
            Write(writer, parts[3]);
            Assert.Equal([0, 3, 4, 1, 2], started);
            writer.Complete();
        }
        Assert.True(one.ToArray().AsSpan().SequenceEqual(many.ToArray()), "the start order changed the file");

        void Write(ParquetWriter writer, RecordBatch part)
        {
            rowsWritten = part.Length;
            writer.Write(part);
        }

        // A run of two segments, then writes of one segment (times are a row's: any rows count alike).
        RecordBatch[] Parts() => [batch.Slice(0, 30_000), batch.Slice(30_000, 5_000), batch.Slice(35_000, 2_500), batch.Slice(37_500, 2_500)];
    }

    [Fact]
    public void AFailingRun_ReportsTheFailureOneThreadMeetsFirst()
    {
        // Three segments and a bit: the first column fails in the third segment, the second in the first. One thread
        // meets the second column's first.
        const int rows = 3 * 16_384 + 500;
        RecordBatch batch = Batch(
            ("late", Fixed(Date64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)(i == 40_000 ? 1 : 0))]), true),
            ("early", Fixed(Date64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)(i == 100 ? 1 : 0))]), true),
            ("ok", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)i)]), true));
        foreach (int threads in (int[])[1, 8])
        {
            using var writer = ParquetWriter.Create(new MemoryStream(), batch.Schema, new ParquetWriteOptions { MaxDegreeOfParallelism = threads });
            var e = Assert.Throws<NotSupportedException>(() => writer.Write(batch));
            Assert.Contains("'early'", e.Message, StringComparison.Ordinal);
            if (threads > 1) Assert.Equal(1, writer.RunsSideBySide);
        }
    }
}
