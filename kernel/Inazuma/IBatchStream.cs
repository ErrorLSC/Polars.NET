using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace Kaminari.Inazuma;

/// <summary>
/// Record batches read one after another, awaited or waited for: a source's rows, and a query's. One read at a time,
/// from any thread; the caller disposes the batches, each of which holds its memory whatever is read after it.
/// </summary>
internal interface IBatchStream : IArrowArrayStream
{
    /// <summary>
    /// The next batch, or null at the end, for a caller that waits: it is read on this thread, and never waits for
    /// work that only another thread of the pool could start.
    /// </summary>
    RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default);
}

internal static class BatchStreams
{
    /// <summary>The next batch of <paramref name="stream"/>; without <paramref name="async"/> the task is done when it returns.</summary>
    public static ValueTask<RecordBatch?> ReadAsync(this IBatchStream stream, bool async, CancellationToken cancellationToken) =>
        async ? stream.ReadNextRecordBatchAsync(cancellationToken)! : new(stream.ReadNextRecordBatch(cancellationToken));
}
