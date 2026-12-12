using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Polars.Config.Tests;

/// <summary>
/// Typed rows written in parallel: a refused value fails the write, and the batches made beside it (ahead of the one
/// that failed, by helpers or by the writing thread) are all freed. Process-wide counters: serial.
/// </summary>
public class TypedRowsAbortMemoryTests
{
    public enum Side { Buy, Sell }

    public sealed record Order(long Id, Side Side, string Note);

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void A_refused_value_frees_the_batches_made_beside_it(int threads)
    {
        Order[] rows = [.. Enumerable.Range(0, 200_000).Select(i => new Order(i, (Side)(i % 2), $"order {i} with a note long enough"))];
        rows[40_000] = rows[40_000] with { Side = (Side)9 };
        long batches = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        using (var stream = new MemoryStream())
        {
            var writer = ParquetWriter<Order>.Create(stream, new ParquetWriteOptions { MaxDegreeOfParallelism = threads });
            Assert.Throws<ArgumentException>(() => writer.WriteRows(rows));
            writer.Dispose();
        }
        Assert.Equal(batches, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }

    public sealed record Timed(long Id, TimeOnly At, string Note);

    /// <summary>
    /// A value refused by the Parquet writer while it encodes (not by the row builder): every batch is let go, those
    /// the writer owns (row groups encoded side by side) and those the caller does.
    /// </summary>
    [Theory]
    [InlineData(BatchOwnership.Writer, 8, false)]
    [InlineData(BatchOwnership.Writer, 8, true)]
    [InlineData(BatchOwnership.Writer, 1, false)]
    [InlineData(BatchOwnership.Caller, 8, false)]
    [InlineData(BatchOwnership.Caller, 8, true)]
    public async Task A_value_refused_while_encoding_frees_every_batch(BatchOwnership ownership, int threads, bool useAsync)
    {
        Timed[] rows = [.. Enumerable.Range(0, 200_000).Select(i => new Timed(i, TimeOnly.FromTimeSpan(TimeSpan.FromSeconds(i % 86_400)), $"note {i % 50}"))];
        rows[120_000] = rows[120_000] with { At = new TimeOnly(1) }; // 100 ns: microseconds cannot hold it
        long batches = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        using (var stream = new MemoryStream())
        {
            var writer = ParquetWriter<Timed>.Create(stream, new ParquetWriteOptions
            {
                MaxDegreeOfParallelism = threads, BatchOwnership = ownership, TimeOfDayUnit = Apache.Arrow.Types.TimeUnit.Microsecond, RowGroupRows = 50_000,
            });
            if (useAsync)
            {
                await Assert.ThrowsAsync<NotSupportedException>(async () =>
                {
                    await writer.WriteRowsAsync(rows);
                    await writer.CompleteAsync();
                });
                await writer.DisposeAsync();
            }
            else
            {
                Assert.Throws<NotSupportedException>(() =>
                {
                    writer.WriteRows(rows);
                    writer.Complete();
                });
                writer.Dispose();
            }
        }
        Assert.Equal(batches, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }
}
