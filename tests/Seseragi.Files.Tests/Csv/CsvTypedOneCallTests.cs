using System.Buffers;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Json;

namespace Seseragi.Files.Tests.Csv;

/// <summary>
/// The one-call typed writes of CSV (as JSON has them): rows written to a file, a stream, a buffer writer, a text writer
/// or a string, blocking or asynchronously, give what a <see cref="CsvWriter{T}"/> writes and read back; a refused row
/// deletes the partial file. JSON's text writer takes rows asynchronously as it does blocking.
/// </summary>
public sealed class CsvTypedOneCallTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-csv-onecall").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private string Path(string name) => System.IO.Path.Combine(_dir, name);

    public sealed record Row(int Id, string? Name, decimal Price, DateOnly Day);

    private static Row[] Rows(int count) =>
        [.. Enumerable.Range(0, count).Select(i => new Row(i, i % 5 == 0 ? null : $"name \"{i}\", here", 12.5m + i / 100m, new DateOnly(2024, 1, 1).AddDays(i)))];

    private static async IAsyncEnumerable<Row> AsyncRows(Row[] rows)
    {
        foreach (Row row in rows)
        {
            if (row.Id % 1000 == 0) await Task.Yield();
            yield return row;
        }
    }

    /// <summary>What a typed writer writes of the rows, as text.</summary>
    private static string Expected(Row[] rows)
    {
        var text = new StringWriter();
        using (CsvWriter<Row> writer = CsvWriter<Row>.Create(text))
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        return text.ToString();
    }

    [Fact]
    public async Task EveryOutput_GetsWhatATypedWriterWrites()
    {
        Row[] rows = Rows(70_000); // more than a batch
        string expected = Expected(rows);
        Assert.StartsWith("Id,Name,Price,Day\n", expected);

        Assert.Equal(expected, CsvWriter.WriteString(rows));
        var text = new StringWriter();
        CsvWriter.WriteRows(text, rows);
        Assert.Equal(expected, text.ToString());
        var asyncText = new StringWriter();
        await CsvWriter.WriteRowsAsync(asyncText, AsyncRows(rows));
        Assert.Equal(expected, asyncText.ToString());

        byte[] bytes = Encoding.UTF8.GetBytes(expected);
        CsvWriter.WriteRows(Path("a.csv"), rows);
        Assert.Equal(bytes, File.ReadAllBytes(Path("a.csv")));
        await CsvWriter.WriteRowsAsync(Path("b.csv"), AsyncRows(rows));
        Assert.Equal(bytes, File.ReadAllBytes(Path("b.csv")));
        using (var stream = new MemoryStream())
        {
            CsvWriter.WriteRows(stream, rows, new CsvWriteOptions { LeaveOpen = true });
            Assert.Equal(bytes, stream.ToArray());
        }
        using (var stream = new MemoryStream())
        {
            await CsvWriter.WriteRowsAsync(stream, AsyncRows(rows), new CsvWriteOptions { LeaveOpen = true });
            Assert.Equal(bytes, stream.ToArray());
        }
        var buffer = new ArrayBufferWriter<byte>();
        CsvWriter.WriteRows(buffer, rows);
        Assert.Equal(bytes, buffer.WrittenSpan.ToArray());
        var asyncBuffer = new ArrayBufferWriter<byte>();
        await CsvWriter.WriteRowsAsync(asyncBuffer, AsyncRows(rows));
        Assert.Equal(bytes, asyncBuffer.WrittenSpan.ToArray());
    }

    [Fact]
    public void RowsWritten_ReadBack()
    {
        Row[] rows = Rows(5000);
        CsvWriter.WriteRows(Path("r.csv"), rows);
        using CsvReader<Row> reader = CsvReader<Row>.Open(Path("r.csv"));
        Assert.Equal(rows, reader.ReadRows().ToArray());
    }

    [Fact]
    public async Task ARefusedRow_DeletesThePartialFile()
    {
        // decimal.MaxValue does not fit decimal(38, 18): the layout refuses the row after a batch was written.
        Row[] rows = [.. Rows(70_000), new Row(-1, "too wide", decimal.MaxValue, new DateOnly(2024, 1, 1))];
        Assert.ThrowsAny<Exception>(() => CsvWriter.WriteRows(Path("x.csv"), rows));
        Assert.False(File.Exists(Path("x.csv")));
        await Assert.ThrowsAnyAsync<Exception>(() => CsvWriter.WriteRowsAsync(Path("y.csv"), AsyncRows(rows)));
        Assert.False(File.Exists(Path("y.csv")));
        Assert.Empty(Directory.EnumerateFiles(_dir));
    }

    /// <summary>
    /// Batches written to a path in one call: a source failing after rows reached the file leaves none (text cut
    /// between two rows would read as complete); no batches at all is refused before the file is touched.
    /// </summary>
    [Theory]
    [InlineData("csv")]
    [InlineData("json")]
    public async Task BatchesThatFail_LeaveNoFile(string format)
    {
        var schema = new Schema([new Field("n", Int64Type.Default, false)], null);
        string path = Path("batches." + format);
        Action<IEnumerable<RecordBatch>> write = format == "csv"
            ? batches => CsvWriter.Write(path, schema, batches, new CsvWriteOptions { MaxDegreeOfParallelism = 1 })
            : batches => JsonWriter.Write(path, schema, batches, new JsonWriteOptions { MaxDegreeOfParallelism = 1 });
        Func<IAsyncEnumerable<RecordBatch>, Task> writeAsync = format == "csv"
            ? batches => CsvWriter.WriteAsync(path, schema, batches)
            : batches => JsonWriter.WriteAsync(path, schema, batches);

        Assert.Equal("the source failed", Assert.Throws<InvalidOperationException>(() => write(Batches())).Message);
        Assert.False(File.Exists(path));
        Assert.Equal("the source failed", (await Assert.ThrowsAsync<InvalidOperationException>(() => writeAsync(BatchesAsync()))).Message);
        Assert.False(File.Exists(path));

        File.WriteAllText(path, "kept");
        Assert.Throws<ArgumentNullException>(() => write(null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => writeAsync(null!));
        Assert.Equal("kept", File.ReadAllText(path));

        IEnumerable<RecordBatch> Batches()
        {
            for (int i = 0; i < 4; i++)
            {
                using var batch = new RecordBatch(schema, [new Int64Array.Builder().AppendRange(Enumerable.Range(0, 200_000).Select(static n => (long)n)).Build(PooledArrowAllocator.Instance)], 200_000);
                yield return batch;
            }
            Assert.True(File.Exists(path));
            throw new InvalidOperationException("the source failed");
        }

        async IAsyncEnumerable<RecordBatch> BatchesAsync()
        {
            await Task.Yield();
            foreach (RecordBatch batch in Batches()) yield return batch;
        }
    }

    [Fact]
    public async Task JsonTextWriter_TakesRowsAsynchronously()
    {
        Row[] rows = Rows(70_000);
        var text = new StringWriter();
        JsonWriter.WriteRows(text, rows);
        var asyncText = new StringWriter();
        await JsonWriter.WriteRowsAsync(asyncText, AsyncRows(rows));
        Assert.Equal(text.ToString(), asyncText.ToString());
        Assert.StartsWith("{\"Id\":0,", text.ToString());
    }
}
