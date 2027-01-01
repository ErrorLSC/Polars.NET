using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;

namespace Kaminari.Inazuma;

/// <summary>The rows of a <see cref="SeriesSource"/>, made as they are read: a batch at a time, however many there are.</summary>
internal sealed class SeriesBatchSource(SeriesSource series) : IBatchSource
{
    private const int BatchRows = 65536;

    private readonly Schema _schema = new([.. ((ILogicalTableSource)series).Schema.Fields.Select(static f => new Field(f.Name, ((LogicalType.Arrow)f.DataType).arrowType, false))], null);

    public string Name => series.Name;

    public string Kind => "numbers";

    public LogicalSchema Schema => ((ILogicalTableSource)series).Schema;

    public IBatchStream Open(IReadOnlyList<int> columns) => new Batches(series, new Schema([.. columns.Select(c => _schema.FieldsList[c])], null), columns);

    private sealed class Batches(SeriesSource series, Schema schema, IReadOnlyList<int> columns) : IBatchStream
    {
        private long _next;

        public Schema Schema => schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int length = (int)Math.Min(BatchRows, series.Count - _next);
            if (length <= 0) return null;
            long at = _next;
            _next += length;
            return new(schema, columns.Select((column, c) => column == 0
                ? RowNumbers.SeriesOf(schema.FieldsList[c].DataType, series.First + series.Step * at, series.Step, length)
                : RowNumbers.Range(at + 1, length)), length);
        }

        public void Dispose()
        {
        }
    }
}
