using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files.Parquet;

namespace Polars.Config.Tests;

/// <summary>
/// A consumer that stops after the first batch leaves no batch memory behind (none waits for the finalizer): the
/// batches decoded but not handed out are disposed. The count of live batch memories is process-wide, hence here,
/// in the serial project.
/// </summary>
public class ParquetEarlyStopTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void StoppingEarly_FreesTheBatchesNotTaken(int parallelism)
    {
        string path = Path.Combine(AppContext.BaseDirectory, "TestData", "parquet", "duckdb_zstd.parquet");
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live;
        using (var file = ParquetFile.Open(path))
        using (var reader = file.OpenReader(new() { BatchSize = 2, MaxDegreeOfParallelism = parallelism }))
        {
            using IEnumerator<RecordBatch> batches = reader.ReadBatches().GetEnumerator();
            Assert.True(batches.MoveNext());
            batches.Current.Dispose();
            Assert.True(NativeBatchMemory.Live > before, "the row group's other batches are still held");
        }
        Assert.Equal(before, NativeBatchMemory.Live);
    }

    /// <summary>
    /// Reading through a filter (FilterRows) frees everything it decoded: the filter's columns, the other columns'
    /// unfiltered batches, the filtered copies' shared memory once the batches are disposed, and the rows past MaxRows.
    /// </summary>
    [Theory]
    [InlineData("Dense", 1, false)]
    [InlineData("Sparse", 1, false)]
    [InlineData("Dense", 8, true)]
    [InlineData("Auto", 8, false)]
    [InlineData("Sparse", 8, true)]
    [InlineData("Masked", 1, false)]
    [InlineData("Masked", 8, true)]
    public void FilteredReads_LeaveNoBatchMemoryBehind(string mode, int parallelism, bool limit)
    {
        string path = Path.Combine(AppContext.BaseDirectory, "TestData", "parquet", "indexed_v1.parquet");
        ScalarExpr key = ScalarExpr.NewColumn("key");
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Or,
            ScalarExpr.NewBinary(BinaryOp.Lt, key, ScalarExpr.NewLiteral(LiteralValue.NewInt64(700))),
            ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("cat"), ScalarExpr.NewLiteral(LiteralValue.NewString("c2"))));
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live;
        using (var file = ParquetFile.Open(path))
        {
            var options = new ParquetReadOptions
            {
                Filter = filter, FilterRows = true, Columns = ["key", "cat", "f"], MaxDegreeOfParallelism = parallelism, BatchSize = 64,
                MaxRows = limit ? 900 : null,
                LateMaterialization = Enum.Parse<LateMaterialization>(mode),
            };
            using var reader = file.OpenReader(options);
            long rows = 0;
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) rows += batch.Length;
            }
            Assert.True(rows > 0);
        }
        Assert.Equal(before, NativeBatchMemory.Live);
    }

    /// <summary>
    /// A column failing while the others of its row group decode side by side (blocking, and asynchronously): what the
    /// other columns made is freed, none waits for the finalizer.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AColumnFailingBesideOthers_LeavesNoBatchMemoryBehind(bool async)
    {
        // Three columns of one row group; a byte in the middle of y's chunk flipped, found by its page's checksum.
        var schema = new Schema([new Apache.Arrow.Field("x", Apache.Arrow.Types.Int64Type.Default, false), new Apache.Arrow.Field("y", Apache.Arrow.Types.Int64Type.Default, false),
            new Apache.Arrow.Field("z", Apache.Arrow.Types.Int64Type.Default, false)], null);
        var columns = new Int64Array.Builder[3];
        for (int c = 0; c < 3; c++)
        {
            columns[c] = new Int64Array.Builder();
            for (int i = 0; i < 20_000; i++) columns[c].Append(i * (c + 1));
        }
        byte[] bytes;
        using (var batch = new RecordBatch(schema, [.. columns.Select(b => (IArrowArray)b.Build())], 20_000))
        using (var memory = new MemoryStream())
        {
            ParquetWriter.Write(memory, schema, [batch], new ParquetWriteOptions { Compression = Kaminari.Seseragi.Files.NoCompression.Instance, Dictionary = false, DataPageRows = 1000, LeaveOpen = true });
            bytes = memory.ToArray();
        }
        using (var file = ParquetFile.Open(bytes.AsMemory()))
        {
            var y = file.Thrift.RowGroups[0].Columns[1].MetaData!;
            bytes[y.DataPageOffset + y.TotalCompressedSize / 2] ^= 0x55;
        }
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live;
        for (int round = 0; round < 3; round++)
        {
            using var file = ParquetFile.Open(bytes.AsMemory());
            using var reader = file.OpenReader(new() { MaxDegreeOfParallelism = 4, VerifyChecksums = true });
            var e = async
                ? await Assert.ThrowsAsync<Kaminari.Seseragi.Files.Parquet.ParquetFormatException>(async () =>
                {
                    await foreach (RecordBatch b in reader.ReadBatchesAsync()) b.Dispose();
                })
                : Assert.Throws<Kaminari.Seseragi.Files.Parquet.ParquetFormatException>(() =>
                {
                    foreach (RecordBatch b in reader.ReadBatches()) b.Dispose();
                });
            Assert.Contains("CRC", e.Message);
        }
        Assert.Equal(before, NativeBatchMemory.Live);
    }

    /// <summary>
    /// A consumer of typed rows that stops early leaves no batch memory behind: the batches being turned into rows on
    /// other threads are waited for and freed, the rows not taken dropped.
    /// </summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(8, false)]
    [InlineData(8, true)]
    public async Task StoppingTypedRowsEarly_FreesTheBatchesNotTaken(int parallelism, bool async)
    {
        string path = Path.Combine(AppContext.BaseDirectory, "TestData", "parquet", "indexed_v1.parquet");
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live;
        using (var file = ParquetFile.Open(path))
        using (ParquetReader<Row> reader = file.OpenReader<Row>(null, new() { BatchSize = 16, MaxDegreeOfParallelism = parallelism }))
        {
            List<long> keys = [];
            if (async)
            {
                await foreach (Row row in reader.ReadRowsAsync())
                {
                    keys.Add(row.Key);
                    if (keys.Count == 40) break;
                }
            }
            else
            {
                keys.AddRange(reader.ReadRows().Take(40).Select(r => r.Key));
            }
            Assert.Equal(Enumerable.Range(0, 40).Select(i => (long)i), keys);
        }
        Assert.Equal(before, NativeBatchMemory.Live);
    }

    public sealed record Row(long Key, string? Cat);
}
