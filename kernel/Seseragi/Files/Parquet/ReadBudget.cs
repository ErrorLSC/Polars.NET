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
    private readonly DecodeThreads _threads = new(parallelism);

    /// <summary>The threads decoding at once.</summary>
    public int Threads => _threads.Threads;

    /// <summary>The scheduler of the column decodes.</summary>
    public ConcurrentExclusiveSchedulerPair Schedulers { get; } = new(TaskScheduler.Default, Math.Max(1, parallelism));

    /// <summary>The threads busy: the column decodes running, and the helpers reading their pages ahead.</summary>
    public WorkBudget Work => _threads.Work;

    /// <inheritdoc cref="DecodeThreads.Decodes"/>
    public WorkGroup Decodes => _threads.Decodes;

    /// <summary>The scratch buffers (chunks fetched, pages decompressed) kept between units.</summary>
    public NativeBufferPool Buffers { get; } = new(buffers);

    /// <summary>The uncompressed bytes of row groups started and not yet taken, beyond the head one.</summary>
    public long Bytes => bytes;

    /// <summary>The bytes of pages read ahead and not yet taken, across the files (see <see cref="Reading.PageReader.AheadBytesPerThread"/>).</summary>
    public ByteBudget AheadBytes { get; } = new((long)Reading.PageReader.AheadBytesPerThread * Math.Max(1, parallelism));

    /// <summary>Whether long strings are written past the caches (threads competing for memory bandwidth).</summary>
    public bool WritesPastCaches => writesPastCaches;

    /// <summary>The requests to the store at once, admitted by file order (null: not bounded).</summary>
    public RequestGate? Requests => requests;

    /// <inheritdoc cref="DecodeThreads.PeakDecoding"/>
    public int PeakDecoding => _threads.PeakDecoding;

    /// <inheritdoc cref="DecodeThreads.PeakHelperDecoding"/>
    public int PeakHelperDecoding => _threads.PeakHelperDecoding;

    /// <inheritdoc cref="DecodeThreads.DecodeStarts"/>
    public void DecodeStarts() => _threads.DecodeStarts();

    /// <inheritdoc cref="DecodeThreads.DecodeEnds"/>
    public void DecodeEnds() => _threads.DecodeEnds();

    public void Dispose()
    {
        Schedulers.Complete();
        Buffers.Dispose();
    }
}
