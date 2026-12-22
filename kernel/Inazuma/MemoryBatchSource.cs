using System.Collections.Concurrent;
using Apache.Arrow;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Statistics;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma;

/// <summary>
/// Record batches in memory as a table. They stay the caller's: what a run reads shares their memory. The optimizer learns
/// their row count, and when it asks for a column the range of whole numbers or dates and what a sample of the rows says of the values, each
/// looked at once (so the batches must not change).
/// </summary>
internal sealed class MemoryBatchSource(string name, Schema schema, IReadOnlyList<RecordBatch> batches) : IBatchSource, ISourceStatistics, IColumnStatisticsSource
{
    private readonly ConcurrentDictionary<string, Lazy<(Int128 Min, Int128 Max)?>> _ranges = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Lazy<FSharpOption<ColumnStatistics>?>> _statistics = new(StringComparer.Ordinal);

    public FSharpOption<long>? EstimatedRows => IrOption.Some(batches.Sum(static b => (long)b.Length));

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column)
    {
        int index = schema.GetFieldIndex(column);
        if (index < 0 || !ColumnSample.Reads(schema.FieldsList[index].DataType)) return null;
        return _statistics.GetOrAdd(column, _ => new(() =>
        {
            ColumnSample sample = ColumnSample.Of([.. batches.Select(b => b.Column(index)).Where(static c => ColumnSample.Reads(c.Data.DataType))], batches.Sum(static b => (long)b.Length));
            var range = TryGetColumnRange(column)?.Value is var (least, greatest) ? FSharpValueOption<ValueTuple<LiteralValue, LiteralValue>>.Some((least, greatest)) : FSharpValueOption<ValueTuple<LiteralValue, LiteralValue>>.None;
            return IrOption.Some(SampledStatistics.Of(sample, range, null));
        })).Value;
    }

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column)
    {
        int index = schema.GetFieldIndex(column);
        if (index < 0 || !ArrowBounds.Reads(schema.FieldsList[index].DataType)) return null;
        return _ranges.GetOrAdd(column, _ => new(Range)).Value is var (min, max) ? IrOption.Some(Tuple.Create(Literal(min), Literal(max))) : null;

        (Int128, Int128)? Range()
        {
            (Int128 Min, Int128 Max)? all = null;
            foreach (RecordBatch batch in batches)
            {
                if (ArrowBounds.Of(batch.Column(index).Data) is not var (low, high)) continue;
                all = all is var (a, z) ? (Int128.Min(a, low), Int128.Max(z, high)) : (low, high);
            }
            return all;
        }

        static LiteralValue Literal(Int128 value) => value > long.MaxValue ? LiteralValue.NewUInt64((ulong)value) : LiteralValue.NewInt64((long)value);
    }

    public string Name => name;

    public LogicalSchema Schema { get; } = new(ListModule.OfSeq(schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public IBatchStream Open(IReadOnlyList<int> columns) => new Batches(new Schema([.. columns.Select(c => schema.FieldsList[c])], null), columns, batches);

    private sealed class Batches(Schema schema, IReadOnlyList<int> columns, IReadOnlyList<RecordBatch> batches) : IBatchStream
    {
        private int _next;

        public Schema Schema => schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            if (_next >= batches.Count) return null;
            RecordBatch batch = batches[_next++];
            // Shared slices hold the memory: the reader disposes them, the batch keeps its own.
            return new(schema, columns.Select(c => ArrowArrayFactory.BuildArray(batch.Column(c).Data.SliceShared(0, batch.Length))), batch.Length);
        }

        public void Dispose()
        {
        }
    }
}
