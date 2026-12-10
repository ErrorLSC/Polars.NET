using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Ipc;
using Field = Apache.Arrow.Field;

namespace Polars.Config.Tests;

/// <summary>
/// A stream reader disposed while it reads ahead leaves no memory behind: the batches decoded ahead are freed, and so are
/// the decodes never started (their bodies and dictionary snapshots) when no helper of the pool was free to start them.
/// The counts of live batch memories and memory owners are process-wide, hence here, in the serial project.
/// </summary>
public class IpcStreamReaderMemoryTests
{
    private static byte[] Stream()
    {
        var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var schema = new Apache.Arrow.Schema([new Field("i", Int64Type.Default, true), new Field("d", type, true)], null);
        using var bytes = new MemoryStream();
        using (IpcWriter writer = IpcWriter.Create(bytes, schema, new IpcWriteOptions { Format = IpcFormat.Stream }))
        {
            for (int b = 0; b < 64; b++)
            {
                var entries = new StringArray.Builder().AppendRange(Enumerable.Range(0, 4).Select(i => $"e{b / 8}_{i}")).Build();
                using var batch = new RecordBatch(schema,
                [
                    new Int64Array.Builder().AppendRange(Enumerable.Range(b * 1000, 1000).Select(i => (long)i)).Build(),
                    new DictionaryArray(type, new Int32Array.Builder().AppendRange(Enumerable.Range(0, 1000).Select(i => i % 4)).Build(), entries),
                ], 1000);
                writer.Write(batch); // the dictionary replaced every 8 batches: a snapshot per change
            }
            writer.Complete();
        }
        return bytes.ToArray();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AReaderDisposedWhileReadingAhead_LeavesNothingBehind(bool starved)
    {
        byte[] stream = Stream();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        void Read()
        {
            using IpcStreamReader reader = IpcStreamReader.Open(new MemoryStream(stream), new IpcReadOptions { MaxDegreeOfParallelism = 6 });
            reader.ReadNext()!.Dispose();
            // The read-ahead thread fills its queue (6 batches) while the consumer waits.
            var waited = System.Diagnostics.Stopwatch.StartNew();
            while (reader.AheadQueued < 6 && waited.Elapsed < TimeSpan.FromSeconds(10)) Thread.Sleep(5);
            Assert.Equal(6, reader.AheadQueued);
        }
        if (starved) StarvedPoolTests.OnAFullPool(Read); // no helper starts a decode: those queued are dropped unstarted
        else Read();
        Assert.Equal(before, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }

    /// <summary>A reader started asynchronously (its batches decoded by tasks) disposed while it reads ahead leaves nothing behind.</summary>
    [Fact]
    public async Task AnAsynchronousReaderDisposedWhileReadingAhead_LeavesNothingBehind()
    {
        byte[] stream = Stream();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        await using (IpcStreamReader reader = await IpcStreamReader.OpenAsync(new MemoryStream(stream), new IpcReadOptions { MaxDegreeOfParallelism = 6 }))
        {
            (await reader.ReadNextAsync())!.Dispose();
            var waited = System.Diagnostics.Stopwatch.StartNew();
            while (reader.AheadQueued < 6 && waited.Elapsed < TimeSpan.FromSeconds(10)) await Task.Delay(5);
            Assert.Equal(6, reader.AheadQueued);
            await Task.Delay(100); // the decodes of the batches queued end
        }
        Assert.Equal(before, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }

    /// <summary>A read filtered by a column it delivers (decoded once, for the filter) leaves nothing behind, in either reader.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AFilteredRead_LeavesNothingBehind(bool stream)
    {
        byte[] bytes = Stream();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        var options = new IpcReadOptions
        {
            Filter = Kaminari.Samidare.IR.ScalarExpr.NewUnary(Kaminari.Samidare.IR.UnaryOp.IsNotNull, Kaminari.Samidare.IR.ScalarExpr.NewColumn("i")),
            FilterRows = true,
            MaxDegreeOfParallelism = 4,
        };
        long rows = 0;
        if (stream)
        {
            using IpcStreamReader reader = IpcStreamReader.Open(new MemoryStream(bytes), options);
            foreach (RecordBatch batch in reader.ReadBatches()) using (batch) rows += batch.Length;
        }
        else
        {
            using IpcFile file = IpcFile.Open(bytes.AsMemory());
            using IpcReader reader = file.OpenReader(options);
            foreach (RecordBatch batch in reader.ReadBatches()) using (batch) rows += batch.Length;
        }
        Assert.Equal(64_000, rows);
        Assert.Equal(before, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// A reader disposed while its read-ahead is blocked in a read (a stream whose reads ignore cancellation) returns
    /// without it; the producer frees what it read ahead once the read ends.
    /// </summary>
    [Fact]
    public async Task AReaderDisposedWhileAReadBlocks_FreesWhatItReadAheadOnceTheReadEnds()
    {
        byte[] stream = Stream();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        using var blocking = new Blocking(stream[..(stream.Length / 16)]); // a few batches: the read-ahead blocks in a read, not for room
        var reader = IpcStreamReader.Open(blocking, new IpcReadOptions { MaxDegreeOfParallelism = 4 }, leaveOpen: true);
        reader.ReadNext()!.Dispose();
        Assert.True(blocking.Blocked.Wait(TimeSpan.FromSeconds(10)), "the reader never blocked in a read");
        reader.Dispose();
        Assert.False(reader.Produced.IsCompleted); // still in the read: nothing freed yet
        blocking.Release();
        await reader.Produced.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(before, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }

    /// <summary>Gives its bytes, then blocks every read until released (then reports the end); ignores cancellation.</summary>
    private sealed class Blocking(byte[] bytes) : System.IO.Stream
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
