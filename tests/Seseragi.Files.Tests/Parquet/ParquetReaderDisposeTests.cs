using System.Diagnostics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// A read that ends early or a reader disposed while it reads: an asynchronous consumer is not held while the row
/// groups started ahead end; a disposed reader reads no more (its read going on ends with ObjectDisposedException),
/// and nothing it decoded is left behind (the leak check of the run).
/// </summary>
public class ParquetReaderDisposeTests
{
    private static byte[] File(int rows, int rowGroupRows)
    {
        var schema = new Apache.Arrow.Schema([new Field("x", Int64Type.Default, false), new Field("y", Int64Type.Default, true)], null);
        var x = new Int64Array.Builder();
        var y = new Int64Array.Builder();
        for (int i = 0; i < rows; i++)
        {
            x.Append(i);
            y.Append(i * 3);
        }
        using var batch = new RecordBatch(schema, [x.Build(), y.Build()], rows);
        using var memory = new MemoryStream();
        ParquetWriter.Write(memory, schema, [batch], new ParquetWriteOptions { RowGroupRows = rowGroupRows, DataPageRows = 100, LeaveOpen = true });
        return memory.ToArray();
    }

    /// <summary>A source in memory but not local (chunks are fetched); each read that begins between two places waits for Go, whatever the cancellation.</summary>
    private sealed class Gated(byte[] bytes) : IRandomAccess
    {
        private readonly TaskCompletionSource _go = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _waiting = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public (long Start, long End) Held;
        public Task Waiting => _waiting.Task;
        public long Length => bytes.Length;
        public void Go() => _go.TrySetResult();

        public int ReadAt(long offset, Span<byte> destination)
        {
            int n = (int)Math.Min(destination.Length, bytes.Length - offset);
            bytes.AsSpan((int)offset, n).CopyTo(destination);
            return n;
        }

        public async ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
        {
            if (offset >= Held.Start && offset < Held.End)
            {
                _waiting.TrySetResult();
                await _go.Task;
            }
            return ReadAt(offset, destination.Span);
        }

        public void Dispose() { }
    }

    [Fact]
    public async Task AnAsyncReadStoppedEarly_AwaitsTheRowGroupsAhead_WithoutHoldingTheConsumer()
    {
        var source = new Gated(File(20_000, 1000));
        await using ParquetFile parquet = await ParquetFile.OpenAsync(source);
        // The third row group waits in its reads. (By its place, not by when a read begins: one of the second begun late would wait for a Go that comes after its batch.)
        source.Held = (Start(2), Start(3));
        await using ParquetReader reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = 4 });
        IAsyncEnumerator<RecordBatch> batches = reader.ReadBatchesAsync().GetAsyncEnumerator();
        Assert.True(await batches.MoveNextAsync());
        batches.Current.Dispose();
        Assert.True(await batches.MoveNextAsync());
        batches.Current.Dispose();
        await source.Waiting.WaitAsync(TimeSpan.FromSeconds(10));
        var watch = Stopwatch.StartNew();
        ValueTask disposing = batches.DisposeAsync();
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(1), $"DisposeAsync held the consumer {watch.ElapsedMilliseconds} ms");
        Assert.False(disposing.IsCompleted); // a row group still reads
        source.Go();
        await disposing.AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        long Start(int rowGroup) => parquet.Thrift.RowGroups[rowGroup].Columns.Min(static c => c.MetaData!.DictionaryPageOffset ?? c.MetaData.DataPageOffset);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task AReaderDisposedWhileItReads_EndsTheRead_AndStartsNoOther(int threads)
    {
        using ParquetFile parquet = ParquetFile.Open(File(20_000, 1000).AsMemory());
        ParquetReader reader = parquet.OpenReader(new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 300 });
        using (IEnumerator<RecordBatch> batches = reader.ReadBatches().GetEnumerator())
        {
            Assert.True(batches.MoveNext());
            batches.Current.Dispose();
            reader.Dispose();
            Assert.Throws<ObjectDisposedException>(() => batches.MoveNext());
        }
        Assert.Throws<ObjectDisposedException>(() => reader.ReadBatches().GetEnumerator().MoveNext());
        using ParquetReader none = parquet.OpenReader(new ParquetReadOptions { RowGroups = [] });
        none.Dispose();
        Assert.Throws<ObjectDisposedException>(() => none.ReadBatches().GetEnumerator().MoveNext()); // even a read of nothing
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await reader.ReadBatchesAsync().GetAsyncEnumerator().MoveNextAsync());
    }
}
