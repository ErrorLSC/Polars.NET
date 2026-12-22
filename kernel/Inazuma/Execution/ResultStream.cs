using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of a query, pulled batch by batch: the rows in plan order. The caller disposes the batches it is given. A read
/// that failed or was cancelled ends the run: the rows it was at are lost, so every later read fails as it did.
/// </summary>
internal sealed class ResultStream(Pipeline pipeline, Schema schema, EngineOptions options) : IArrowArrayStream
{
    private readonly Worker _worker = new(pipeline, options);
    private readonly BlockAppender _result = new(schema);
    private IArrowArrayStream? _source;
    private RecordBatch? _batch;
    private ExceptionDispatchInfo? _failure;
    private bool _disposed;

    public Schema Schema => schema;

    public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _failure?.Throw();
        try
        {
            return await ReadNextAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _failure = ExceptionDispatchInfo.Capture(e);
            CloseSource();
            throw;
        }
    }

    private async ValueTask<RecordBatch?> ReadNextAsync(CancellationToken cancellationToken)
    {
        while (_result.Rows < options.BatchRows && !_worker.Finished)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_batch is not null)
            {
                if (_worker.RunBlock(_result)) continue;
                _batch.Dispose();
                _batch = null;
            }
            _source ??= pipeline.Source!.Open([.. pipeline.Columns.Select(static c => c.Ordinal)]);
            _batch = await _source.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false);
            if (_batch is null) _worker.Finished = true;
            else _worker.Open(_batch);
        }
        if (_worker.Finished) CloseSource(); // as soon as nothing more is read
        return _result.Rows > 0 ? _result.Take() : null;
    }

    private void CloseSource()
    {
        _batch?.Dispose();
        _source?.Dispose();
        (_batch, _source) = (null, null);
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        CloseSource();
        _result.Dispose();
        _worker.Dispose();
    }
}
