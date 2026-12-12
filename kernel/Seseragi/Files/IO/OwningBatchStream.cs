using Apache.Arrow;

namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// A reader's batches as an Arrow stream that owns them (a stream import, a C stream export): each batch is disposed
/// when the next one is read or the stream is disposed.
/// </summary>
internal sealed class OwningBatchStream(Schema schema, IEnumerable<RecordBatch> batches) : Apache.Arrow.Ipc.IArrowArrayStream
{
    private readonly IEnumerator<RecordBatch> _batches = batches.GetEnumerator();
    private RecordBatch? _current;

    public Schema Schema => schema;

    public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
    {
        _current?.Dispose();
        _current = _batches.MoveNext() ? _batches.Current : null;
        return ValueTask.FromResult(_current);
    }

    public void Dispose()
    {
        _current?.Dispose();
        _current = null;
        _batches.Dispose();
    }
}
