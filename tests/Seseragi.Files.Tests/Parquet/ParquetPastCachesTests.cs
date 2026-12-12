using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Strings are written past the caches only where row groups decode side by side on more than one thread: several row
/// groups of a file, or a dataset's files. One row group never, however many columns and however busy its threads;
/// one thread never. Read synchronously or asynchronously alike, the values the same either way.
/// </summary>
public sealed class ParquetPastCachesTests
{
    private const int Rows = 20_000;

    private static byte[] Write(int columns, int rowGroupRows = Rows)
    {
        Field[] fields = [.. Enumerable.Range(0, columns).Select(c => new Field($"s{c}", StringType.Default, false))];
        var schema = new Schema(fields, null);
        var random = new Random(11);
        IArrowArray[] arrays = [.. Enumerable.Range(0, columns).Select(c =>
        {
            var builder = new StringArray.Builder();
            for (int i = 0; i < Rows; i++) builder.Append($"{c}-{i:D8}-{random.Next():D10}"); // past the 12 bytes kept in a view
            return (IArrowArray)builder.Build(PooledArrowAllocator.Instance);
        })];
        using var stream = new MemoryStream();
        using (var batch = new RecordBatch(schema, arrays, Rows))
        {
            // Uncompressed: no pages read ahead, so no helper takes a thread of the read.
            ParquetWriter.Write(stream, schema, [batch], new ParquetWriteOptions { Compression = NoCompression.Instance, RowGroupRows = rowGroupRows, LeaveOpen = true });
        }
        return stream.ToArray();
    }

    private static (List<string> Rows, (int Started, int PastCaches) Decodes) Read(byte[] bytes, int threads)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using var reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads });
        List<string> rows = ArrowRender.Rows(reader.ReadBatches());
        return (rows, reader.Decodes);
    }

    private static async Task<(List<string> Rows, (int Started, int PastCaches) Decodes)> ReadAsync(byte[] bytes, int threads)
    {
        using ParquetFile file = ParquetFile.Open(bytes);
        using var reader = file.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads });
        List<RecordBatch> batches = [];
        await foreach (RecordBatch batch in reader.ReadBatchesAsync()) batches.Add(batch);
        List<string> rows = ArrowRender.Rows(batches);
        foreach (RecordBatch batch in batches) batch.Dispose();
        return (rows, reader.Decodes);
    }

    [Fact]
    public async Task One_Column_Of_One_Row_Group_Never_Writes_Past_The_Caches()
    {
        byte[] bytes = Write(columns: 1);
        var (rows, decodes) = Read(bytes, threads: 8);
        Assert.Equal(Rows, rows.Count);
        Assert.Equal((1, 0), decodes);
        var (read, asynchronously) = await ReadAsync(bytes, threads: 8);
        Assert.Equal(rows, read);
        Assert.Equal((1, 0), asynchronously);
    }

    /// <summary>
    /// More columns than threads, every thread at work and decodes waiting for one: still a single row group's
    /// strings, which stay in the caches (the bandwidth they would save is not the limit).
    /// </summary>
    [Fact]
    public async Task One_Row_Group_Never_Writes_Past_The_Caches_However_Many_Columns()
    {
        byte[] bytes = Write(columns: 6);
        var (expected, _) = Read(bytes, threads: 1);
        for (int i = 0; i < 3; i++)
        {
            var (rows, decodes) = Read(bytes, threads: 2);
            Assert.Equal(expected, rows);
            Assert.Equal((6, 0), decodes);
            var (read, asynchronously) = await ReadAsync(bytes, threads: 2);
            Assert.Equal(expected, read);
            Assert.Equal((6, 0), asynchronously);
        }
    }

    [Fact]
    public async Task One_Thread_Never_Writes_Past_The_Caches()
    {
        byte[] bytes = Write(columns: 3, rowGroupRows: Rows / 4);
        var (rows, decodes) = Read(bytes, threads: 1);
        Assert.Equal(Rows, rows.Count);
        Assert.Equal((12, 0), decodes);
        var (read, asynchronously) = await ReadAsync(bytes, threads: 1);
        Assert.Equal(rows, read);
        Assert.Equal((12, 0), asynchronously);
    }

    /// <summary>
    /// Several row groups on more than one thread: every decode writes past the caches, one column (decoded on the
    /// row group's own thread) or several (side by side), read synchronously or not.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Several_Row_Groups_Write_Past_The_Caches(int columns)
    {
        byte[] bytes = Write(columns, rowGroupRows: Rows / 4);
        var (expected, _) = Read(bytes, threads: 1);
        var (rows, decodes) = Read(bytes, threads: 2);
        Assert.Equal(expected, rows);
        Assert.Equal((4 * columns, 4 * columns), decodes);
        var (read, asynchronously) = await ReadAsync(bytes, threads: 2);
        Assert.Equal(expected, read);
        Assert.Equal((4 * columns, 4 * columns), asynchronously);
    }

    /// <summary>A dataset's file (a reader on the dataset's budget): its files' row groups decode side by side.</summary>
    [Theory]
    [InlineData(2, 2)]
    [InlineData(1, 0)]
    public void A_Datasets_File_Writes_Past_The_Caches_Unless_On_One_Thread(int threads, int past)
    {
        byte[] bytes = Write(columns: 2);
        var (expected, _) = Read(bytes, threads: 1);
        using ParquetFile file = ParquetFile.Open(bytes);
        using var budget = new ReadBudget(threads, bytes: 1 << 20, buffers: 8);
        using var reader = new ParquetReader(file, new ParquetReadOptions { MaxDegreeOfParallelism = threads }, budget);
        Assert.Equal(expected, ArrowRender.Rows(reader.ReadBatches()));
        Assert.Equal((2, past), reader.Decodes);
    }
}
