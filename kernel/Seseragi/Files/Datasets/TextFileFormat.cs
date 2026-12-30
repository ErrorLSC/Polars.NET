using Apache.Arrow;
using Kaminari.Seseragi.Files.IO.Writing;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// Text files of rows (CSV, JSON) for a <see cref="DatasetSink{TPartition}"/>, written by a <see cref="RowWriter{TCell}"/>
/// each. Rows come as runs of the caller's batches; a run of the format's batch rows or more is written as it is (a slice
/// of the batch, encoded before the write returns, on the writer's threads), shorter runs are encoded at once on the
/// calling thread into the file's piece being filled (<see cref="RowWriter{TCell}.AppendRows"/>: a partitioned write
/// hands each partition a few rows of each batch, which then cost no write each, nor a copy before encoding). What the
/// encoding reads of a batch (its cells) is made once per batch for every file (<see cref="SourcesOpen"/>): every file's
/// writer has the same schema and options, so reads a batch alike.
/// </summary>
/// <param name="batchRows">The rows from which a run is written as it is (encoded on the writer's threads).</param>
internal abstract class TextFileFormat<TCell>(int batchRows) : DatasetFileFormat
{
    private readonly int _batchRows = batchRows;
    // The batches the runs come from, and their cells (made by the first file that reads one).
    private readonly object _lock = new();
    private RecordBatch[] _sources = [];
    private BatchCells<TCell>?[] _cells = [];

    /// <summary>The partition columns are in text files too: some engines read no Hive partitions from them.</summary>
    public sealed override bool IncludesPartitionColumns => true;

    /// <summary>A file's writer over <paramref name="stream"/>: its rows' writer, and the cells it reads of a batch.</summary>
    protected abstract (RowWriter<TCell> Rows, Func<RecordBatch, BatchCells<TCell>> CellsOf) Create(Stream stream);

    public sealed override DatasetFileWriter Open(Stream stream)
    {
        var (rows, cellsOf) = Create(stream);
        return new Writer(this, rows, cellsOf);
    }

    public sealed override void SourcesOpen(IReadOnlyList<RecordBatch> sources)
    {
        lock (_lock)
        {
            _sources = [.. sources];
            _cells = new BatchCells<TCell>?[sources.Count];
        }
    }

    public sealed override void SourcesDone()
    {
        lock (_lock)
        {
            foreach (BatchCells<TCell>? cells in _cells) cells?.Dispose();
            _sources = [];
            _cells = [];
        }
    }

    // The cells of a batch given to SourcesOpen (made once, under the lock, by the writer asking first), or null for
    // another batch. The arrays change only between the writes of the batches (SourcesOpen, SourcesDone): read without
    // the lock.
    private BatchCells<TCell>? CellsOf(RecordBatch batch, Func<RecordBatch, BatchCells<TCell>> cellsOf)
    {
        int index = System.Array.IndexOf(_sources, batch);
        if (index < 0) return null;
        if (Volatile.Read(ref _cells[index]) is { } made) return made;
        lock (_lock)
        {
            if (_cells[index] is not { } cells) Volatile.Write(ref _cells[index], cells = cellsOf(batch));
            return cells;
        }
    }

    /// <summary>A file's writer.</summary>
    private sealed class Writer(TextFileFormat<TCell> format, RowWriter<TCell> rows, Func<RecordBatch, BatchCells<TCell>> cellsOf) : DatasetFileWriter
    {
        /// <summary>The bytes written, the rows still on their way written first (a measure that waits).</summary>
        protected override long MeasureBytes()
        {
            rows.Flush();
            return rows.BytesWritten;
        }

        protected override void WriteCore(RecordBatch batch, int start, int count)
        {
            if (count >= format._batchRows || rows.EncodesApart(count))
            {
                rows.Write(start == 0 && count == batch.Length ? batch : batch.Slice(start, count));
                return;
            }
            if (format.CellsOf(batch, cellsOf) is { } shared)
            {
                rows.AppendRows(shared, start, count);
                return;
            }
            BatchCells<TCell> cells = cellsOf(batch);
            try
            {
                rows.AppendRows(cells, start, count);
            }
            finally
            {
                cells.Dispose();
            }
        }

        /// <summary>The rows encoded, not handed to the writes yet.</summary>
        public override long HeldBytes => rows.OpenBytes;

        public override long BytesWritten => rows.BytesWritten;

        /// <summary>Hands the rows encoded to the writes (to hold less memory).</summary>
        public override void EndChunk() => rows.HandOff();

        public override object? Complete()
        {
            rows.Complete();
            rows.Dispose();
            return null;
        }

        public override void Abort()
        {
            rows.Abort();
            rows.Dispose();
        }
    }
}
