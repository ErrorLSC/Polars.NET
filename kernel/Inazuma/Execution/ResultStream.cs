using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of a query, pulled batch by batch: the rows in plan order; the first read runs every stage but the last. The
/// caller disposes the batches it is given. A read that failed or was cancelled ends the run: the rows it was at are
/// lost, so every later read fails as it did.
/// </summary>
internal sealed class ResultStream(Stage[] stages, Schema schema, EngineOptions options) : IArrowArrayStream
{
    private readonly BlockAppender _result = new(schema);
    private int _stage;
    private Worker? _worker; // of the stage being run
    private IGathering? _gathering;
    private IRowBlocks? _gathered; // by the stage before
    private IArrowArrayStream? _source;
    private RecordBatch? _batch;
    private ExceptionDispatchInfo? _failure;
    private bool _finished, _disposed;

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
            Close();
            throw;
        }
    }

    private async ValueTask<RecordBatch?> ReadNextAsync(CancellationToken cancellationToken)
    {
        // A last stage that takes no rows needs none of the others.
        if (!_finished && _worker is null && stages[^1].Pipeline.Limits.Any(static l => l.Take == 0)) _finished = true;
        while (!_finished && _result.Rows < options.BatchRows)
        {
            Stage stage = stages[_stage];
            _worker ??= Start(stage);
            _gathering ??= stage.Sink?.Start();
            if (await RunBlockAsync(stage.Pipeline, _worker, (IBlockSink?)_gathering ?? _result, cancellationToken).ConfigureAwait(false)) continue;
            // The stage is at its end: what it read goes, what it gathered is read next.
            Close(ref _worker);
            CloseInput();
            if (_gathering is null) _finished = true;
            else
            {
                _gathered = _gathering.Finish();
                _gathering = null;
                _stage++;
            }
        }
        return _result.Rows > 0 ? _result.Take() : null;
    }

    private Worker Start(Stage stage)
    {
        Worker worker = new(stage.Pipeline, options);
        if (_gathered is not null) worker.Open(_gathered);
        return worker;
    }

    /// <summary>Runs one block, reading on where a batch is at its end; false when the stage needs no more rows, or there are none.</summary>
    private async ValueTask<bool> RunBlockAsync(Pipeline pipeline, Worker worker, IBlockSink sink, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        while (!worker.Finished)
        {
            if (worker.RunBlock(sink)) return !worker.Finished;
            if (pipeline.Source is null) return false;
            Close(ref _batch);
            _source ??= pipeline.Source.Open([.. pipeline.Columns.Select(static c => c.Ordinal)]);
            _batch = await _source.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false);
            if (_batch is null) return false;
            worker.Open(_batch);
        }
        return false;
    }

    private static void Close<T>(ref T? owned) where T : class, IDisposable
    {
        owned?.Dispose();
        owned = null;
    }

    private void CloseInput()
    {
        Close(ref _batch);
        Close(ref _source);
        Close(ref _gathered);
    }

    private void Close()
    {
        Close(ref _worker);
        CloseInput();
        Close(ref _gathering);
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        Close();
        _result.Dispose();
    }
}
