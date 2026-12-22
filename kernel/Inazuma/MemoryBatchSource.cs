using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma;

/// <summary>Record batches in memory as a table. They stay the caller's: what a run reads shares their memory.</summary>
internal sealed class MemoryBatchSource(string name, Schema schema, IReadOnlyList<RecordBatch> batches) : IBatchSource
{
    public string Name => name;

    public LogicalSchema Schema { get; } = new(ListModule.OfSeq(schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public IArrowArrayStream Open(IReadOnlyList<int> columns) => new Batches(new Schema([.. columns.Select(c => schema.FieldsList[c])], null), columns, batches);

    private sealed class Batches(Schema schema, IReadOnlyList<int> columns, IReadOnlyList<RecordBatch> batches) : IArrowArrayStream
    {
        private int _next;

        public Schema Schema => schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            if (_next >= batches.Count) return new((RecordBatch?)null);
            RecordBatch batch = batches[_next++];
            // Shared slices hold the memory: the reader disposes them, the batch keeps its own.
            return new(new RecordBatch(schema, columns.Select(c => ArrowArrayFactory.BuildArray(batch.Column(c).Data.SliceShared(0, batch.Length))), batch.Length));
        }

        public void Dispose()
        {
        }
    }
}
