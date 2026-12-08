using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Strings are written past the caches only while memory bandwidth is the limit: as a column's decode starts, every
/// thread of the read at work or a decode waiting for one. One column, or one thread, never; more columns than
/// threads, the first ones at least. The values the same either way.
/// </summary>
public sealed class ParquetPastCachesTests
{
    private static byte[] Write(int columns, int rows = 20_000)
    {
        Field[] fields = [.. Enumerable.Range(0, columns).Select(c => new Field($"s{c}", StringType.Default, false))];
        var schema = new Schema(fields, null);
        var random = new Random(11);
        IArrowArray[] arrays = [.. Enumerable.Range(0, columns).Select(c =>
        {
            var builder = new StringArray.Builder();
            for (int i = 0; i < rows; i++) builder.Append($"{c}-{i:D8}-{random.Next():D10}"); // past the 12 bytes kept in a view
            return (IArrowArray)builder.Build(PooledArrowAllocator.Instance);
        })];
        using var stream = new MemoryStream();
        using (var batch = new RecordBatch(schema, arrays, rows))
        {
            // Uncompressed: no pages read ahead, so no helper takes a thread of the read.
            ParquetWriter.Write(stream, schema, [batch], new ParquetWriteOptions { Compression = NoCompression.Instance, LeaveOpen = true });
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

    /// <summary>
    /// Read asynchronously, column decodes wait in a scheduler, unseen: several columns write past the caches, as
    /// before, one never.
    /// </summary>
    [Fact]
    public async Task Read_Asynchronously_Several_Columns_Write_Past_The_Caches()
    {
        byte[] bytes = Write(columns: 6);
        var (expected, _) = Read(bytes, threads: 1);
        var (rows, decodes) = await ReadAsync(bytes, threads: 2);
        Assert.Equal(expected, rows);
        Assert.Equal((6, 6), decodes);
        var (one, alone) = await ReadAsync(Write(columns: 1), threads: 8);
        Assert.Equal(20_000, one.Count);
        Assert.Equal((1, 0), alone);
    }

    [Fact]
    public void One_Column_Never_Writes_Past_The_Caches()
    {
        byte[] bytes = Write(columns: 1);
        var (rows, decodes) = Read(bytes, threads: 8);
        Assert.Equal(20_000, rows.Count);
        Assert.Equal((1, 0), decodes); // no other decode, threads left
    }

    [Fact]
    public void One_Thread_Never_Writes_Past_The_Caches()
    {
        byte[] bytes = Write(columns: 6);
        var (rows, decodes) = Read(bytes, threads: 1);
        Assert.Equal(20_000, rows.Count);
        Assert.Equal((6, 0), decodes);
    }

    [Fact]
    public void More_Columns_Than_Threads_Write_Past_The_Caches()
    {
        byte[] bytes = Write(columns: 6);
        var (expected, _) = Read(bytes, threads: 1);
        for (int i = 0; i < 5; i++)
        {
            var (rows, decodes) = Read(bytes, threads: 2);
            Assert.Equal(expected, rows);
            Assert.Equal(6, decodes.Started);
            // The first decode finds the others waiting, or both threads at work (a helper running one).
            Assert.InRange(decodes.PastCaches, 1, 6);
        }
    }
}
