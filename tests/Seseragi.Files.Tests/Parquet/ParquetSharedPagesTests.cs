using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Long strings read as views that stay in the pages they were decompressed to (<see cref="ParquetReadOptions.SharePages"/>): the rows are those of a read that copies them,
/// whatever the pages, the threads and the way the rows are read, and they outlive the reader.
/// </summary>
public sealed class ParquetSharedPagesTests
{
    private static readonly string[] s_parts = ["a", "of text ", "жизнь ", "中文", "\U0001F600", "https://example.org/", "é"];

    // Values of every length around those a view holds and a vector is wide, ASCII and not, some null in the second column.
    private static RecordBatch Rows(int seed, int count)
    {
        Random random = new(seed);
        StringArray.Builder texts = new(), some = new();
        BinaryArray.Builder bytes = new();
        Int64Array.Builder numbers = new();
        for (int i = 0; i < count; i++)
        {
            StringBuilder text = new();
            int most = random.Next(4) == 0 ? s_parts.Length : 2, parts = random.Next(random.Next(3) == 0 ? 40 : 6);
            for (int p = 0; p < parts; p++) text.Append(s_parts[random.Next(most)]);
            texts.Append(text.ToString());
            if (random.Next(5) == 0) some.AppendNull();
            else some.Append(text.ToString());
            bytes.Append(Encoding.Latin1.GetBytes(text.ToString()).AsSpan());
            numbers.Append(i);
        }
        Schema schema = new([new("n", Int64Type.Default, true), new("text", StringType.Default, true), new("some", StringType.Default, true), new("bytes", BinaryType.Default, true)], null);
        return new(schema, [numbers.Build(), texts.Build(), some.Build(), bytes.Build()], count);
    }

    private static byte[] Write(RecordBatch batch, ParquetWriteOptions options)
    {
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, batch.Schema, [batch], options with { LeaveOpen = true });
        return stream.ToArray();
    }

    private static List<RecordBatch> Batches(byte[] bytes, ParquetReadOptions options)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using ParquetReader reader = file.OpenReader(options);
        return [.. reader.ReadBatches()];
    }

    private static List<string> Read(byte[] bytes, ParquetReadOptions options)
    {
        // Looked at once the reader and its file are gone.
        List<string> rows = [];
        foreach (RecordBatch batch in Batches(bytes, options))
        {
            using (batch) rows.AddRange(ArrowRender.Rows(batch));
        }
        return rows;
    }

    [Theory]
    [InlineData(100_000, 40_000, 0)] // pages of a few hundred KB, all rows in one row group
    [InlineData(1 << 20, 9_000, 0)]
    [InlineData(20_000, 40_000, 0)]  // pages too small to be shared
    [InlineData(100_000, 40_000, 2)]
    public void TheRows_AreThoseOfAReadThatCopies(int pageBytes, int rowGroupRows, int version)
    {
        using RecordBatch batch = Rows(pageBytes + rowGroupRows, 30_000);
        foreach (IParquetCompression compression in (IParquetCompression[])[SnappyCompression.Instance, new ZstandardCompression(), NoCompression.Instance])
        {
            byte[] bytes = Write(batch, new() { Compression = compression, Dictionary = false, DataPageBytes = pageBytes, DataPageRows = int.MaxValue, RowGroupRows = rowGroupRows, DataPageVersion = version == 2 ? ParquetPageVersion.V2 : ParquetPageVersion.V1 });
            ScalarExpr few = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("n"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(777))), texts = ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("text"), ScalarExpr.NewLiteral(LiteralValue.NewString("o")));
            foreach (ParquetReadOptions options in (ParquetReadOptions[])
                [new(), new() { BatchSize = 1_000 }, new() { BatchSize = 1_000, SliceTarget = 5_000 }, new() { FromEnd = true }, new() { Filter = few, FilterRows = true }, new() { Filter = texts, FilterRows = true }, new() { MaxRows = 7_001 }])
            {
                List<string> copied = Read(bytes, options with { SharePages = false, MaxDegreeOfParallelism = 1 });
                Assert.NotEmpty(copied);
                foreach (int threads in (int[])[1, 4]) Assert.Equal(copied, Read(bytes, options with { MaxDegreeOfParallelism = threads }));
            }
        }
    }

    /// <summary>Nothing of the values is copied: the batch's data buffers are the pages.</summary>
    [Fact]
    public void ABatch_HoldsThePages()
    {
        using RecordBatch batch = Rows(1, 20_000);
        byte[] bytes = Write(batch, new() { Compression = SnappyCompression.Instance, Dictionary = false, DataPageBytes = 200_000, DataPageRows = int.MaxValue });
        long Data(bool share)
        {
            List<RecordBatch> read = Batches(bytes, new() { Columns = ["text"], SharePages = share, MaxDegreeOfParallelism = 1 });
            long held = read.Sum(static b => b.Column(0).Data.Buffers.Skip(2).Sum(static d => (long)d.Length));
            foreach (RecordBatch one in read) one.Dispose();
            return held;
        }
        // With the lengths in between, and the short values that views hold.
        Assert.True(Data(share: true) >= Data(share: false) + 4 * 10_000);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AValueThatIsNotUtf8_IsRefused(bool share)
    {
        foreach (int length in (int[])[5, 14, 20, 90])
        {
            BinaryArray.Builder texts = new();
            for (int i = 0; i < 4_000; i++)
            {
                byte[] text = [.. Enumerable.Repeat((byte)'x', i == 3_333 ? length : 40)];
                if (i == 3_333) text[^2] = 0xD0; // a lead without its second byte
                texts.Append(text.AsSpan());
            }
            using BinaryArray raw = texts.Build();
            Schema schema = new([new("text", StringType.Default, true)], null);
            StringArray wrong = new(new ArrayData(StringType.Default, raw.Length, 0, 0, raw.Data.Buffers));
            byte[] bytes = Write(new RecordBatch(schema, [wrong], 4_000), new() { Compression = SnappyCompression.Instance, Dictionary = false, DataPageBytes = 1 << 20, DataPageRows = int.MaxValue });
            using ParquetFile file = ParquetFile.Open(bytes);
            using ParquetReader reader = file.OpenReader(new() { SharePages = share });
            Assert.Contains("UTF-8", Assert.Throws<ParquetFormatException>(() => { foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose(); }).Message);
        }
    }
}
