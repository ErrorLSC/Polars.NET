using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.IO.Writing;

namespace Polars.Config.Tests;

/// <summary>
/// Writers' helpers of the pool take the threads free: seen only on a quiet pool (here, among serial tests). Helpers
/// are help, never a dependency, so on a busy pool none may start; the bounds (never more threads than the budget) are
/// checked beside the other writer tests, under any load.
/// </summary>
public class WriterBudgetTests
{
    [Fact]
    public void CsvWriters_SharingABudget_UseTheThreadsFree()
    {
        var random = new Random(5);
        double[][] parts = [.. Enumerable.Range(0, 12).Select(_ => Enumerable.Range(0, 20_000).Select(_ => random.NextDouble() * 1000).ToArray())];
        var schema = new Schema([new Apache.Arrow.Field("d", DoubleType.Default, true)], null);
        var options = new CsvWriteOptions { MaxDegreeOfParallelism = 4, PieceBytes = 4096, WindowPieces = 256 };

        // Alone: a helper encodes beside the caller (tried a few times: the pool's workers come as they free up).
        int alone = 0;
        for (int attempt = 0; attempt < 20 && alone < 2; attempt++)
        {
            using var writer = CsvWriter.Create(new MemoryStream(), schema, options with { Budget = new EncodeBudget(4) });
            Write(writer);
            alone = writer.PeakEncoding;
        }
        Assert.InRange(alone, 2, 4);

        // Two at once: more than one thread of the budget at work.
        int peakEncoding = 0;
        for (int attempt = 0; attempt < 20 && peakEncoding < 2; attempt++)
        {
            var shared = new EncodeBudget(4);
            Parallel.For(0, 2, _ =>
            {
                using var writer = CsvWriter.Create(new MemoryStream(), schema, options with { Budget = shared });
                Write(writer);
            });
            peakEncoding = shared.PeakEncoding;
        }
        Assert.InRange(peakEncoding, 2, 4);

        void Write(CsvWriter writer)
        {
            foreach (double[] part in parts)
            {
                var values = new DoubleArray.Builder();
                values.AppendRange(part);
                using var batch = new RecordBatch(schema, [values.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], part.Length);
                writer.Write(batch);
            }
            writer.Complete();
        }
    }

    /// <summary>
    /// An asynchronous write's helpers take a thread of the budget once they start, never while they wait in the pool's
    /// queue: on a pool with no worker free, the caller encodes its batch alone and leaves every thread of the budget
    /// free for other writers while its queued helper waits.
    /// </summary>
    [Fact]
    public async Task AnAsyncWritesQueuedHelpers_HoldNoThreadOfTheBudget()
    {
        var random = new Random(6);
        var schema = new Schema([new Apache.Arrow.Field("d", DoubleType.Default, true)], null);
        var values = new DoubleArray.Builder();
        values.AppendRange(Enumerable.Range(0, 20_000).Select(_ => random.NextDouble() * 1000));
        using var batch = new RecordBatch(schema, [values.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], 20_000);
        var shared = new EncodeBudget(2);
        var options = new CsvWriteOptions { MaxDegreeOfParallelism = 2, PieceBytes = 4096, WindowPieces = 256, Budget = shared };
        using var output = new MemoryStream();
        using var writer = CsvWriter.Create(output, schema, options);
        Task write = Task.CompletedTask;
        int free = -1;
        bool pending = false;
        var own = new Thread(() => StarvedPoolTests.OnAFullPool(() =>
        {
            write = writer.WriteAsync(batch).AsTask(); // the caller's batch: encoded by the caller, its helper queued
            pending = !write.IsCompleted;
            free = shared.Free;
        }));
        own.Start();
        own.Join();
        await write;
        await writer.CompleteAsync();
        Assert.True(pending, "the write waits for its queued helper");
        Assert.Equal(2, free);
        Assert.Equal(20_001, System.Text.Encoding.UTF8.GetString(output.ToArray()).Split('\n', StringSplitOptions.RemoveEmptyEntries).Length);
    }
}
