using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of a query, pulled batch by batch: the rows in plan order; the first read runs every stage but the last. The
/// caller disposes the batches it is given. A read that failed or was cancelled ends the run: the rows it was at are
/// lost, so every later read fails as it did.
/// </summary>
internal sealed class ResultStream(Stage[] stages, Schema schema, EngineOptions options) : IBatchStream
{
    private readonly ResultRows _result = new(schema, options.BatchRows);
    private int _stage;
    private StageRun? _run; // of the stage at hand
    private IRowBlocks? _gathered; // by the stage before, until this one runs
    private ExceptionDispatchInfo? _failure;
    private bool _finished, _disposed;

    public Schema Schema => schema;

    public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => DualMode.Sync(ReadAsync(async: false, cancellationToken));

    public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => ReadAsync(async: true, cancellationToken);

    private async ValueTask<RecordBatch?> ReadAsync(bool async, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _failure?.Throw();
        try
        {
            // A last stage that takes no rows needs none of the others.
            if (_run is null && stages[^1].Pipeline.Limits.Any(static l => l.Take == 0)) _finished = true;
            while (!_finished && !_result.IsReady)
            {
                if (_run is null)
                {
                    _run = new(stages[_stage], _gathered, _result, options);
                    _gathered = null;
                }
                if (await _run.StepAsync(async, cancellationToken).ConfigureAwait(false)) continue;
                // The stage is at its end: what it read goes, what it gathered is read next.
                if (_stage == stages.Length - 1) _finished = true;
                else
                {
                    _gathered = _run.Finish();
                    _stage++;
                }
                CloseRun();
            }
            return _result.Take();
        }
        catch (Exception e)
        {
            _failure = ExceptionDispatchInfo.Capture(e);
            Close();
            throw;
        }
    }

    private void CloseRun()
    {
        _run?.Dispose();
        _run = null;
    }

    private void Close()
    {
        CloseRun();
        _gathered?.Dispose();
        _gathered = null;
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        Close();
        _result.Dispose();
    }

    /// <summary>
    /// The rows of the result on their way into batches of at least <paramref name="batchRows"/>: a piece of about that
    /// many is a batch as it is, smaller ones are put together.
    /// </summary>
    private sealed class ResultRows(Schema schema, int batchRows) : IOrderedSink, IDisposable
    {
        private readonly BlockAppender _rows = new(schema);
        private RecordBatch? _whole;

        public Schema Schema => schema;

        /// <summary>Whether a batch is there to take.</summary>
        public bool IsReady => _whole is not null || _rows.Rows >= batchRows;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => _rows.Append(columns, length, scratch, share);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) =>
            _rows.Append(columns, length, keep, kept, scratch, share);

        public void Append(RecordBatch piece)
        {
            if (_rows.Rows == 0 && piece.Length >= batchRows / 2)
            {
                _whole = piece; // taken before the next one comes
                return;
            }
            using (piece) _rows.Append(piece);
        }

        /// <summary>The rows there are; null without any.</summary>
        public RecordBatch? Take()
        {
            if (_whole is not { } whole) return _rows.Rows > 0 ? _rows.Take() : null;
            _whole = null;
            return whole;
        }

        public void Dispose()
        {
            _whole?.Dispose();
            _rows.Dispose();
        }
    }
}
