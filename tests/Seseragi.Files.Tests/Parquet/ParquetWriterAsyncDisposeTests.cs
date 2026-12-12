using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The asynchronous API around a row group written behind (its bytes on their way to the stream while the next rows
/// come): disposing awaits it instead of blocking a thread on it, and a call's cancellation token cancels the call,
/// never the row group it handed over.
/// </summary>
public sealed class ParquetWriterAsyncDisposeTests
{
    /// <summary>A stream whose writes (all but the 4-byte magic) wait for a gate to open, or for their token.</summary>
    private sealed class GatedStream : MemoryStream
    {
        public TaskCompletionSource Gate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (buffer.Length > 4)
            {
                Entered.TrySetResult();
                await Gate.Task.WaitAsync(cancellationToken).ConfigureAwait(false); // a cancelled write fails, as a real stream's
            }
            Write(buffer.Span);
        }
    }

    private static RecordBatch Rows(int rows) =>
        Batch(("a", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)i)]), true),
            ("b", Strings([.. Enumerable.Range(0, rows).Select(i => "v" + (i % 100))]), true));

    /// <summary>
    /// Rows enough for a row group's bytes to be on their way to the stream when the write returns: caller-owned row
    /// groups are sealed, then laid out as the next one closes; writer-owned ones laid out as a third opens.
    /// </summary>
    private static (ParquetWriteOptions Options, int Rows) WrittenBehind(BatchOwnership ownership) => ownership == BatchOwnership.Caller
        ? (new ParquetWriteOptions { MaxDegreeOfParallelism = 4, RowGroupRows = 4000, LeaveOpen = true }, 10_000)
        : (new ParquetWriteOptions { MaxDegreeOfParallelism = 4, RowGroupRows = 1000, LeaveOpen = true, BatchOwnership = ownership }, 3000);

    private static long ReadRows(byte[] file)
    {
        using ParquetFile parquet = ParquetFile.Open(file.AsMemory());
        return parquet.Metadata.RowCount;
    }

    [Theory]
    [InlineData(BatchOwnership.Caller)]
    [InlineData(BatchOwnership.Writer)]
    public async Task DisposeAsync_AwaitsTheRowGroupWrittenBehind(BatchOwnership ownership)
    {
        var (options, rows) = WrittenBehind(ownership);
        using var stream = new GatedStream();
        var writer = ParquetWriter.Create(stream, Rows(1).Schema, options);
        await writer.WriteAsync(Rows(rows));
        await stream.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30)); // a row group's bytes on their way
        writer.Abort();
        ValueTask disposing = writer.DisposeAsync();
        Assert.False(disposing.IsCompleted, "DisposeAsync blocked on the write in flight instead of awaiting it");
        stream.Gate.SetResult();
        await disposing;
        Assert.False(stream.ToArray().AsSpan()[^4..].SequenceEqual("PAR1"u8)); // given up: no footer
    }

    [Theory]
    [InlineData(BatchOwnership.Caller)]
    [InlineData(BatchOwnership.Writer)]
    public async Task ACancelledToken_CancelsTheCall_NotTheRowGroupItHandedOver(BatchOwnership ownership)
    {
        var (options, rows) = WrittenBehind(ownership);
        using var stream = new GatedStream();
        await using (var writer = ParquetWriter.Create(stream, Rows(1).Schema, options))
        {
            using var cts = new CancellationTokenSource();
            await writer.WriteAsync(Rows(rows), cts.Token);
            await stream.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            cts.Cancel(); // the call returned: its rows belong to the file
            stream.Gate.SetResult();
            await writer.CompleteAsync();
        }
        Assert.Equal(rows, ReadRows(stream.ToArray()));
    }

    [Theory]
    [InlineData(BatchOwnership.Caller)]
    [InlineData(BatchOwnership.Writer)]
    public async Task ACallWithATokenCancelledAlready_DoesNothing_AndTheWriterGoesOn(BatchOwnership ownership)
    {
        using var stream = new MemoryStream();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await using (var writer = ParquetWriter.Create(stream, Rows(1).Schema, new ParquetWriteOptions { LeaveOpen = true, BatchOwnership = ownership }))
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.WriteAsync(Rows(500), cancelled.Token).AsTask());
            await writer.WriteAsync(Rows(300));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.EndRowGroupAsync(cancelled.Token).AsTask());
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.CompleteAsync(cancelled.Token).AsTask());
            await writer.CompleteAsync();
        }
        Assert.Equal(300, ReadRows(stream.ToArray()));
    }
}
