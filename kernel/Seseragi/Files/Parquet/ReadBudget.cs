using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// The threads and memory several readers share when a dataset drives them unit by unit: one scheduler running at
/// most <c>parallelism</c> column decodes at once, one pool of scratch buffers, and the bytes of row groups that may be
/// in flight ahead of the consumer, and (from a remote store) the requests at once. Owned by the dataset's read; the
/// readers neither complete nor dispose it.
/// </summary>
internal sealed class ReadBudget(int parallelism, long bytes, int buffers, bool writesPastCaches, RequestGate? requests = null) : IDisposable
{
    /// <summary>The threads decoding at once.</summary>
    public int Threads { get; } = Math.Max(1, parallelism);

    /// <summary>The scheduler of the column decodes.</summary>
    public ConcurrentExclusiveSchedulerPair Schedulers { get; } = new(TaskScheduler.Default, Math.Max(1, parallelism));

    /// <summary>The threads busy: the column decodes running, and the helpers reading their pages ahead.</summary>
    public WorkBudget Work { get; } = new(Math.Max(1, parallelism));

    /// <summary>
    /// Blocking: the column decodes of every file's row groups in flight, one queue across the files, so that the
    /// threads waiting for them do the oldest first (the work on few row groups at once, their data in cache).
    /// </summary>
    public WorkGroup Decodes => LazyInitializer.EnsureInitialized(ref _decodes, () => new WorkGroup(Work)); // readers open on several threads

    private WorkGroup? _decodes;

    /// <summary>The scratch buffers (chunks fetched, pages decompressed) kept between units.</summary>
    public NativeBufferPool Buffers { get; } = new(buffers);

    /// <summary>The uncompressed bytes of row groups started and not yet taken, beyond the head one.</summary>
    public long Bytes => bytes;

    /// <summary>Whether long strings are written past the caches (threads competing for memory bandwidth).</summary>
    public bool WritesPastCaches => writesPastCaches;

    /// <summary>The requests to the store at once, admitted by file order (null: not bounded).</summary>
    public RequestGate? Requests => requests;

    private int _decoding, _peakDecoding, _helping, _peakHelping;

    /// <summary>The most decodes running at once: units decoding their columns in turn, or columns of a unit side by side (for tests).</summary>
    public int PeakDecoding => Volatile.Read(ref _peakDecoding);

    /// <summary>
    /// The most decodes running at once on helpers of <see cref="Decodes"/> (each holding a thread of <see cref="Work"/>,
    /// so at most <see cref="Threads"/>); the others ran on threads that joined them (for tests).
    /// </summary>
    public int PeakHelperDecoding => Volatile.Read(ref _peakHelping);

    /// <summary>A decode starts on a thread (counted for <see cref="PeakDecoding"/> and <see cref="PeakHelperDecoding"/>).</summary>
    public void DecodeStarts()
    {
        Raise(ref _peakDecoding, Interlocked.Increment(ref _decoding));
        if (_decodes?.OnHelper == true) Raise(ref _peakHelping, Interlocked.Increment(ref _helping));

        static void Raise(ref int peak, int now)
        {
            int seen;
            while (now > (seen = Volatile.Read(ref peak)) && Interlocked.CompareExchange(ref peak, now, seen) != seen) { }
        }
    }

    /// <summary>That decode is done (on the thread it started on).</summary>
    public void DecodeEnds()
    {
        Interlocked.Decrement(ref _decoding);
        if (_decodes?.OnHelper == true) Interlocked.Decrement(ref _helping);
    }

    public void Dispose()
    {
        Schedulers.Complete();
        Buffers.Dispose();
    }
}
