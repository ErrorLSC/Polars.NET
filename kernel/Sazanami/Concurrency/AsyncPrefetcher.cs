using System.Collections.Concurrent;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Interop;

namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Process-wide settings of background async prefetch.
/// </summary>
public static class PrefetchOptions
{
    /// <summary>The environment variable that holds the default buffer size.</summary>
    public const string EnvKey = "SAZANAMI_PREFETCH_SIZE";

    private static int _defaultBufferSize = ReadDefaultFromEnv();

    /// <summary>
    /// Background async prefetch batch count. Default is 2. Can be set by the environment variable <see cref="EnvKey"/>.
    /// </summary>
    public static int DefaultBufferSize
    {
        get => _defaultBufferSize;
        set
        {
            if (value <= 0) throw new ArgumentOutOfRangeException(nameof(value), "Must be greater than 0");
            _defaultBufferSize = value;
            Environment.SetEnvironmentVariable(EnvKey, value.ToString());
        }
    }

    private static int ReadDefaultFromEnv() =>
        int.TryParse(Environment.GetEnvironmentVariable(EnvKey), out int size) && size > 0 ? size : 2;
}

/// <summary>
/// For RecordBatch DataFlow, enable background async prefetch
/// </summary>
public static class PrefetchExtensions
{
    public static IEnumerable<RecordBatch> Prefetch(this IEnumerable<RecordBatch> source, int? bufferSize = null)
    {
        int actualSize = bufferSize ?? PrefetchOptions.DefaultBufferSize;

        return new PrefetchingEnumerable(source, actualSize);
    }
    private sealed class PrefetchingEnumerable(IEnumerable<RecordBatch> source, int bufferSize) : IEnumerable<RecordBatch>
    {
        public IEnumerator<RecordBatch> GetEnumerator() => new PrefetchingEnumerator(source.GetEnumerator(), bufferSize);
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    // The source read ahead on a thread of its own (DedicatedThreads, not a worker of the pool: it blocks in the source's
    // reads and while the buffer is full), up to bufferSize batches; the consumer waits only for that thread, which is
    // running.
    private sealed class PrefetchingEnumerator : IEnumerator<RecordBatch>
    {
        private readonly IEnumerator<RecordBatch> _source;
        private readonly BlockingCollection<RecordBatch> _buffer;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _producer;

        private RecordBatch? _current;
        private Exception? _backgroundException;
        private bool _isDisposed;

        public PrefetchingEnumerator(IEnumerator<RecordBatch> source, int bufferSize)
        {
            _source = source;
            _buffer = new BlockingCollection<RecordBatch>(new ConcurrentQueue<RecordBatch>(), bufferSize);
            _producer = DedicatedThreads.Run(Produce);
        }

        private void Produce()
        {
            try
            {
                while (!_cts.IsCancellationRequested && _source.MoveNext())
                {
                    RecordBatch batch = _source.Current;
                    try
                    {
                        _buffer.Add(batch, _cts.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        batch.Dispose(); // the consumer stopped: no one takes it
                        return;
                    }
                }
            }
            catch (OperationCanceledException) when (_cts.IsCancellationRequested) { /* Normal Cancellation */ }
            catch (Exception ex) { Volatile.Write(ref _backgroundException, ex); }
            finally { _buffer.CompleteAdding(); }
        }

        public bool MoveNext()
        {
            ObjectDisposedException.ThrowIf(_isDisposed, this);

            _current?.Dispose();
            _current = null;

            // The batches read before a failure come first, then the failure.
            if (_buffer.TryTake(out RecordBatch? batch, Timeout.Infinite))
            {
                _current = batch;
                return true;
            }
            if (Volatile.Read(ref _backgroundException) is { } failure)
                throw new InvalidOperationException("Prefetch Pipeline Crashed.", failure);
            return false;
        }

        public RecordBatch Current => _current ?? throw new InvalidOperationException("No current batch.");
        object System.Collections.IEnumerator.Current => Current;
        public void Reset() => throw new NotSupportedException();

        public void Dispose()
        {
            if (_isDisposed) return;
            _isDisposed = true;

            // Stop the producer and wait for it (a running thread: at most its read under way), so that the source is
            // never disposed while it reads, and no batch comes after those freed here.
            _cts.Cancel();
            ((Task)_producer).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult(); // Produce keeps its failures

            _current?.Dispose();
            while (_buffer.TryTake(out RecordBatch? batch)) batch.Dispose();

            try
            {
                _source.Dispose();
            }
            catch
            {
                // catch potential exceptions to make sure dispose be done
            }

            _buffer.Dispose();
            _cts.Dispose();
        }
    }
}
