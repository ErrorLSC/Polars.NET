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
    private readonly SharedRows?[] _gathered = new SharedRows?[stages.Length]; // by the stages before, those still to be read
    private readonly int[] _readers = [.. stages.Select((_, s) => stages.Sum(other => other.Reads.Count(read => read == s)))]; // to come, of each stage
    private readonly int[] _probers = [.. stages.Select((_, s) => stages.Sum(other => other.Probes.Count(probed => probed == s)))]; // to come, of each stage's table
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
            while (!_finished && !_result.IsReady)
            {
                _run ??= new(stages[_stage], _gathered, _result, options);
                if (await _run.StepAsync(async, cancellationToken).ConfigureAwait(false)) continue;
                // The stage is at its end: what no later one reads goes, what it gathered is there for those that do.
                if (_stage == stages.Length - 1) _finished = true;
                else
                {
                    IRowBlocks rows = _run.Finish(cancellationToken);
                    _gathered[_stage] = new(rows, rows.Rows);
                }
                CloseRun();
                foreach (int probed in stages[_stage].Probes)
                {
                    if (--_probers[probed] == 0) (_gathered[probed]?.Blocks as JoinRows)?.CloseTable();
                }
                foreach (int read in stages[_stage].Reads)
                {
                    if (--_readers[read] == 0) Release(read);
                }
                _stage++;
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
        for (int s = 0; s < _gathered.Length; s++) Release(s);
    }

    private void Release(int stage)
    {
        _gathered[stage]?.Release();
        _gathered[stage] = null;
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
        private readonly Queue<RecordBatch> _whole = []; // before those in _rows

        public Schema Schema => schema;

        /// <summary>Whether a batch is there to take.</summary>
        public bool IsReady => _whole.Count > 0;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
        {
            _rows.Append(columns, length, scratch, share);
            Cut();
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
        {
            _rows.Append(columns, length, keep, kept, scratch, share);
            Cut();
        }

        public void Append(RecordBatch piece)
        {
            if (_rows.Rows == 0 && piece.Length >= batchRows / 2 && piece.Length > 0)
            {
                _whole.Enqueue(piece);
                return;
            }
            using (piece) _rows.Append(piece);
            Cut();
        }

        private void Cut()
        {
            if (_rows.Rows >= batchRows) _whole.Enqueue(_rows.Take());
        }

        /// <summary>The next rows there are; null without any.</summary>
        public RecordBatch? Take() => _whole.TryDequeue(out RecordBatch? whole) ? whole : _rows.Rows > 0 ? _rows.Take() : null;

        public void Dispose()
        {
            foreach (RecordBatch whole in _whole) whole.Dispose();
            _whole.Clear();
            _rows.Dispose();
        }
    }
}
