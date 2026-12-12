using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Field = Apache.Arrow.Field;

namespace Polars.Config.Tests;

/// <summary>
/// A Parquet dataset read asynchronously side by side, failing on a damaged file or stopped early, leaves no task whose
/// failure nobody observed (the planning of each file hands its row count to the next one's). The event is
/// process-wide, hence here, in the serial project.
/// </summary>
public class ParquetDatasetTaskTests
{
    private static byte[] File(int first)
    {
        var schema = new Apache.Arrow.Schema([new Field("a", Int32Type.Default, true)], null);
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { RowGroupRows = 5 }))
        {
            writer.Write(new RecordBatch(schema, [new Int32Array.Builder().AppendRange(Enumerable.Range(first, 10)).Build()], 10));
            writer.Complete();
        }
        return stream.ToArray();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAsynchronousReadSideBySide_FailingOrStoppedEarly_LeavesNoUnobservedFailure(bool stopEarly)
    {
        var store = new MemoryFileStore();
        for (int i = 0; i < 8; i++) store.Add($"d/{i}.parquet", !stopEarly && i == 3 ? [.. "PAR1"u8, .. new byte[100], .. "PAR1"u8] : File(i * 10));
        for (int i = 0; i < 3; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
        int unobserved = 0;
        void Observe(object? sender, UnobservedTaskExceptionEventArgs e) => Interlocked.Increment(ref unobserved);
        TaskScheduler.UnobservedTaskException += Observe;
        try
        {
            for (int round = 0; round < 20; round++)
            {
                using var dataset = await ParquetDataset.OpenAsync("d/", new ParquetDatasetOptions { Store = store });
                using var reader = dataset.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 4 });
                try
                {
                    await foreach (RecordBatch batch in reader.ReadBatchesAsync())
                    {
                        batch.Dispose();
                        if (stopEarly) break;
                    }
                    Assert.True(stopEarly, "the damaged file was not met");
                }
                catch (ParquetFormatException e) when (!stopEarly)
                {
                    Assert.Contains("d/3.parquet", e.Message);
                }
            }
            await Task.Delay(100);
            for (int i = 0; i < 3; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= Observe;
        }
        Assert.Equal(0, unobserved);
    }
}
