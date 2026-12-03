using System.Buffers;
using System.Collections;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="PrefetchExtensions.Prefetch"/>: the source read ahead on a thread of its own; its batches come in order,
/// those read before a failure before the failure; stopping early frees every batch read and disposes the source once
/// its last read has ended.
/// </summary>
public class PrefetchTests
{
    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern ArrowBuffer OwnedBuffer(IMemoryOwner<byte> owner);

    private static readonly Schema Values = new([new Field("v", Int32Type.Default, false)], null);

    /// <summary>Memory that counts its disposals.</summary>
    private sealed class Counted(Source source) : IMemoryOwner<byte>
    {
        private readonly byte[] _bytes = new byte[4];
        private int _disposals;

        public Memory<byte> Memory => _bytes;

        public void Dispose()
        {
            if (Interlocked.Increment(ref _disposals) == 1) Interlocked.Increment(ref source.Freed);
            else Interlocked.Increment(ref source.FreedTwice);
        }
    }

    /// <summary>
    /// Batches of one value each (0, 1, …), each read slowly, failing after <c>failAfter</c> of them; records whether it
    /// was disposed while a read was under way, or read after it was disposed.
    /// </summary>
    private sealed class Source(int count, int failAfter = -1, int readMs = 0) : IEnumerable<RecordBatch>, IEnumerator<RecordBatch>
    {
        public int Made, Freed, FreedTwice;
        public bool Disposed, DisposedWhileReading, ReadAfterDisposed;
        private int _reading;
        private RecordBatch _current = null!;

        public RecordBatch Current => _current;
        object IEnumerator.Current => _current;

        public bool MoveNext()
        {
            if (Volatile.Read(ref Disposed)) ReadAfterDisposed = true;
            Interlocked.Increment(ref _reading);
            try
            {
                if (readMs > 0) Thread.Sleep(readMs);
                if (Made == failAfter) throw new IOException("source");
                if (Made == count) return false;
                var owner = new Counted(this);
                BitConverter.TryWriteBytes(owner.Memory.Span, Made);
                _current = new RecordBatch(Values, [new Int32Array(new ArrayData(Int32Type.Default, 1, 0, 0, [ArrowBuffer.Empty, OwnedBuffer(owner)]))], 1);
                Made++;
                return true;
            }
            finally
            {
                Interlocked.Decrement(ref _reading);
            }
        }

        public void Dispose()
        {
            if (Volatile.Read(ref _reading) > 0) DisposedWhileReading = true;
            Volatile.Write(ref Disposed, true);
        }

        public void Reset() => throw new NotSupportedException();
        public IEnumerator<RecordBatch> GetEnumerator() => this;
        IEnumerator IEnumerable.GetEnumerator() => this;
    }

    private static int Value(RecordBatch batch) => ((Int32Array)batch.Column(0)).GetValue(0)!.Value;

    [Fact]
    public void Batches_ComeInOrder_TheSourcesFailureAfterThoseReadBeforeIt()
    {
        var source = new Source(10, failAfter: 5);
        using IEnumerator<RecordBatch> batches = source.Prefetch(bufferSize: 2).GetEnumerator();
        Thread.Sleep(200); // the source has failed by now, its last batches still in the buffer
        List<int> values = [];
        var error = Assert.Throws<InvalidOperationException>(() =>
        {
            while (batches.MoveNext()) values.Add(Value(batches.Current));
        });
        Assert.IsType<IOException>(error.InnerException);
        Assert.Equal([0, 1, 2, 3, 4], values);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(3)]
    public void StoppingEarly_FreesEveryBatchRead_AndDisposesTheSourceAfterItsLastRead(int taken)
    {
        var source = new Source(1000, readMs: 20);
        using (IEnumerator<RecordBatch> batches = source.Prefetch(bufferSize: 2).GetEnumerator())
        {
            for (int i = 0; i < taken; i++)
            {
                Assert.True(batches.MoveNext());
                Assert.Equal(i, Value(batches.Current));
            }
            Thread.Sleep(10); // a read under way when the consumer stops
        }
        Assert.True(source.Disposed);
        Assert.False(source.DisposedWhileReading, "the source was disposed while the producer read it");
        Assert.False(source.ReadAfterDisposed, "the source was read after it was disposed");
        Assert.Equal(source.Made, Volatile.Read(ref source.Freed)); // every batch made freed, once
        Assert.Equal(0, source.FreedTwice);
    }
}
