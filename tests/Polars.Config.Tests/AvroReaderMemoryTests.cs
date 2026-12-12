using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;

namespace Polars.Config.Tests;

/// <summary>
/// An Avro reader disposed while it reads ahead leaves no memory behind: the batches decoded ahead are freed, and so are
/// the runs of blocks never decoded (their bytes) when no helper of the pool was free to start them, and the reader's
/// buffers. The counts of live memory are process-wide, hence here, in the serial project.
/// </summary>
public class AvroReaderMemoryTests
{
    private const string Here = nameof(AvroReaderMemoryTests);

    private static byte[] File()
    {
        using var bytes = new MemoryStream();
        AvroWriter.WriteRows(bytes, Enumerable.Range(0, 64_000).Select(i => new Row(i, $"text {i}")), new AvroWriteOptions { BlockSize = 8 * 1024, LeaveOpen = true });
        return bytes.ToArray();
    }

    /// <summary>Runs <paramref name="read"/> with the native buffers it makes recorded, then checks that none and no batch memory is left.</summary>
    private static async Task LeavesNothingBehind(Func<Task> read)
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long batches = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        bool enabled = NativeLeakTracking.Enabled;
        Func<string?>? context = NativeLeakTracking.Context;
        NativeLeakTracking.Context = () => Here;
        NativeLeakTracking.Enabled = true;
        try
        {
            await read();
        }
        finally
        {
            NativeLeakTracking.Enabled = enabled;
            NativeLeakTracking.Context = context;
        }
        Assert.DoesNotContain(NativeLeakTracking.Live, a => a.Context == Here);
        Assert.Equal(batches, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }

    private static void FillsItsQueue(AvroReader reader, int units)
    {
        var waited = System.Diagnostics.Stopwatch.StartNew();
        while (reader.AheadQueued < units && waited.Elapsed < TimeSpan.FromSeconds(10)) Thread.Sleep(5);
        Assert.Equal(units, reader.AheadQueued);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AReaderDisposedWhileReadingAhead_LeavesNothingBehind(bool starved)
    {
        byte[] file = File();
        return LeavesNothingBehind(() =>
        {
            void Read()
            {
                using AvroReader reader = AvroReader.Open(file, new AvroReadOptions { MaxDegreeOfParallelism = 6, BatchSize = 1000 });
                using IEnumerator<RecordBatch> batches = reader.ReadBatches().GetEnumerator();
                Assert.True(batches.MoveNext());
                batches.Current.Dispose();
                FillsItsQueue(reader, 6); // the read-ahead thread fills its queue while the consumer waits
            }
            if (starved) StarvedPoolTests.OnAFullPool(Read); // no helper starts a decode: the runs queued are dropped undecoded
            else Read();
            return Task.CompletedTask;
        });
    }

    /// <summary>A reader begun asynchronously (its runs decoded by tasks) disposed while it reads ahead leaves nothing behind.</summary>
    [Fact]
    public Task AnAsynchronousReaderDisposedWhileReadingAhead_LeavesNothingBehind() =>
        LeavesNothingBehind(async () =>
        {
            await using AvroReader reader = await AvroReader.OpenAsync(new MemoryStream(File()), new AvroReadOptions { MaxDegreeOfParallelism = 6, BatchSize = 1000 });
            await using IAsyncEnumerator<RecordBatch> batches = reader.ReadBatchesAsync().GetAsyncEnumerator();
            Assert.True(await batches.MoveNextAsync());
            batches.Current.Dispose();
            FillsItsQueue(reader, 6);
        });

    /// <summary>
    /// A reader disposed while its read-ahead is blocked in a read (a stream whose reads ignore cancellation) returns
    /// without it; the producer frees what it read ahead, and the reader's buffers, once the read ends.
    /// </summary>
    [Fact]
    public Task AReaderDisposedWhileAReadBlocks_FreesWhatItReadAheadOnceTheReadEnds() =>
        LeavesNothingBehind(async () =>
        {
            byte[] file = File();
            using var blocking = new Blocking(file[..(file.Length / 40)]); // a few runs: the read-ahead blocks in a read, not for room
            var reader = AvroReader.Open(blocking, new AvroReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 1000, LeaveOpen = true });
            using (IEnumerator<RecordBatch> batches = reader.ReadBatches().GetEnumerator())
            {
                Assert.True(batches.MoveNext());
                batches.Current.Dispose();
                Assert.True(blocking.Blocked.Wait(TimeSpan.FromSeconds(10)), "the reader never blocked in a read");
            }
            reader.Dispose();
            Assert.False(reader.Produced.IsCompleted); // still in the read: nothing freed yet
            blocking.Release();
            await reader.Produced.WaitAsync(TimeSpan.FromSeconds(10));
        });

    private sealed record Row(long Id, string Text);

    /// <summary>Gives its bytes, then blocks every read until released (then reports the end); ignores cancellation.</summary>
    private sealed class Blocking(byte[] bytes) : Stream
    {
        private readonly ManualResetEventSlim _released = new();
        private int _at;

        public ManualResetEventSlim Blocked { get; } = new();

        public void Release() => _released.Set();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            if (_at == bytes.Length)
            {
                Blocked.Set();
                _released.Wait();
                return 0;
            }
            int n = Math.Min(buffer.Length, bytes.Length - _at);
            bytes.AsSpan(_at, n).CopyTo(buffer);
            _at += n;
            return n;
        }

        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
