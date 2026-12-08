using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="ParquetWriter"/> reusing what a page takes: page jobs come back to their pool once their pages are in the
/// file and serve later pages (of the same file or the next), page values come back to their column writer; a file
/// written with jobs and values that served other pages before (in other roles: dictionary pages and plain ones, other
/// columns, other files) is the file written with new ones. (That a page allocates next to nothing on the managed heap
/// is checked in the serial project: the count needs the leak record off.)
/// </summary>
public sealed class ParquetWriterReuseTests
{
    /// <summary>
    /// Every type, small pages (many a column), a dictionary full early (pages of a chunk dictionary-encoded, then
    /// plain), long strings cut short in the page index, format 2, checksums, size statistics, several row groups.
    /// </summary>
    private static ParquetWriteOptions Options(int threads, PageJobPool jobs) => new()
    {
        MaxDegreeOfParallelism = threads,
        PageJobs = jobs,
        Compression = new ZstandardCompression(),
        DataPageVersion = ParquetPageVersion.V2,
        DataPageRows = 200,
        DictionaryPageBytes = 2048,
        StatisticsTruncateLength = 6,
        WriteChecksums = true,
        RowGroupRows = 3000,
    };

    private static byte[] Write(RecordBatch batch, ParquetWriteOptions options)
    {
        var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, batch.Schema, options with { LeaveOpen = true }))
        {
            writer.Write(batch);
            writer.Complete();
        }
        return stream.ToArray();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void Reused_jobs_and_values_write_the_file_new_ones_write(int threads)
    {
        RecordBatch batch = ParquetWriteData.Wide(301, 10_000), other = ParquetWriteData.Wide(302, 7_000);
        var none = new PageJobPool(maxSpare: 0);
        byte[] expected = Write(batch, Options(threads, none)); // a job a page, never reused
        Assert.Equal(0, none.Spare);
        var pool = new PageJobPool();
        Write(other, Options(threads, pool)); // the jobs of another file's pages first
        Assert.True(pool.Spare > 0);
        Assert.Equal(expected, Write(batch, Options(threads, pool)));
        Assert.Equal(expected, Write(batch, Options(threads, pool)));
    }

    [Fact]
    public void Every_job_comes_back_to_its_pool_and_serves_the_next_file()
    {
        RecordBatch batch = ParquetWriteData.Wide(303, 10_000);
        // One thread: the pages in flight at once the same in both files.
        var pool = new PageJobPool();
        Write(batch, Options(1, pool));
        int spare = pool.Spare;
        Assert.True(spare > 0);
        Write(batch, Options(1, pool)); // took the spare jobs (no more were made), gave them back
        Assert.Equal(spare, pool.Spare);
    }

    [Fact]
    public void A_failed_write_lets_every_page_go_and_its_jobs_serve_the_next()
    {
        // Dictionary-encoded columns (pages taken from their writers, encoded and compressed by helpers, many in flight)
        // and a column failing late: the pages in flight then (encoded or not, never committed) give back their memory
        // (the suite's leak check sees any block kept), and their jobs serve a file written next as new ones would.
        const int rows = 3 * 16_384 + 500;
        RecordBatch failing = Batch(
            ("words", Strings([.. Enumerable.Range(0, rows).Select(i => $"word {i % 37}")]), true),
            ("small", Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(i => (int?)(i % 11))]), true),
            ("late", Fixed(Date64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)(i == 45_000 ? 1 : 0))]), true));
        var pool = new PageJobPool();
        ParquetWriteOptions options = new() { MaxDegreeOfParallelism = 8, PageJobs = pool, DataPageRows = 50 };
        using (var writer = ParquetWriter.Create(new MemoryStream(), failing.Schema, options))
            Assert.Throws<NotSupportedException>(() => writer.Write(failing));
        Assert.True(pool.Spare > 0);
        RecordBatch batch = ParquetWriteData.Wide(305, 5_000);
        Assert.Equal(Write(batch, Options(3, new PageJobPool(maxSpare: 0))), Write(batch, Options(3, pool)));
    }
}
