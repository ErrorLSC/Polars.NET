using System.Collections.Concurrent;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Statistics;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma;

/// <summary>
/// Record batches in memory as a table. They stay the caller's: what a run reads shares their memory, and so may its result: a
/// batch of a result that is columns of the table as they are holds the whole buffers of the table's batch it was cut from, however
/// few its rows, until it is disposed. The optimizer learns
/// their row count, and when it asks for a column the range of whole numbers or dates and what a sample of the rows says of the values, each
/// looked at once (so the batches must not change).
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="schema">The columns.</param>
/// <param name="batches">The rows.</param>
/// <param name="order">
/// The columns the rows come sorted by, if the caller says so (<see cref="ISourceOrdering"/>): the first key first, each compared as a
/// sort compares it.
/// </param>
/// <param name="declaredOrder">
/// What is made of <paramref name="order"/>: trusted without a check, ignored, or checked: the read of a plan that leans on it then
/// checks all the rows first, once, and fails naming the first row out of order.
/// </param>
/// <param name="hold">Keeps the batches while a run reads them or a statistic is taken of them (<see cref="IBatchSource.Hold"/>); null: they live as long as the table.</param>
internal sealed class MemoryBatchSource(string name, Schema schema, IReadOnlyList<RecordBatch> batches, IReadOnlyList<(string Column, SortKey Order)>? order = null,
    DeclaredOrder declaredOrder = DeclaredOrder.Trust, Func<IDisposable>? hold = null) : IBatchSource, ISourceStatistics, IColumnStatisticsSource, ISourceOrdering
{
    private readonly (int Column, string Name, SortKey Order)[] _order = Keys(schema, declaredOrder == DeclaredOrder.Ignore ? [] : order ?? []);
    private string _name = name;
    private Lazy<string?>? _outOfOrder; // what is wrong with the order said, found by the first read that leans on it

    private static (int, string, SortKey)[] Keys(Schema schema, IReadOnlyList<(string Column, SortKey Order)> order)
    {
        foreach (var (column, _) in order)
        {
            if (schema.GetFieldIndex(column) is var at && (at < 0 || schema.FieldsList[at].Name != column))
                throw new ArgumentException($"The rows are said to come sorted by '{column}', which is no column of the table.", nameof(order));
            if (!ArrowOrder.CanOrder(schema.FieldsList[at].DataType))
                throw new ArgumentException($"The rows are said to come sorted by '{column}', but values of type {schema.FieldsList[at].DataType.Name} have no order.", nameof(order));
        }
        return [.. order.Select(key => (schema.GetFieldIndex(key.Column), key.Column, key.Order))];
    }

    // (A key without a null in any row is in order with the nulls at either end.)
    public FSharpList<ColumnOrder> RowOrder => field ??= ListModule.OfSeq(_order.Select(key => new ColumnOrder(key.Name, key.Order.Descending,
        batches.Any(b => ArrowNulls.MayHold(b.Column(key.Column))) ? FSharpValueOption<bool>.Some(!key.Order.NullsFirst) : FSharpValueOption<bool>.None)));

    // The first row that sorts before the one above it, as the read's error says it; null where the rows come as said.
    private string? OutOfOrder()
    {
        using OrderCheck check = new([.. _order.Select(static key => key.Order)]);
        int[] keys = [.. _order.Select(static key => key.Column)];
        foreach (RecordBatch batch in batches)
        {
            if (check.Check(batch, keys, out OrderBreak broken)) continue;
            var (_, column, key) = _order[broken.Key];
            string tied = broken.Key == 0 ? "" : $" (the keys before it tie: {string.Join(", ", _order[..broken.Key].Select(static k => $"'{k.Name}'"))})";
            return $"Row {broken.Row} of '{_name}' sorts before the row above it by '{column}'{tied}: {broken.Value} after {broken.Previous}, while the table was said to come sorted by "
                   + $"'{column}' {(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}, and the query leans on that (a sort was left out for it, a join merges its sides by it, or groups are made as its rows come). "
                   + "Give the table with DeclaredOrder.Ignore to have the query run without it.";
        }
        return null;
    }

    private readonly ConcurrentDictionary<string, Lazy<(Int128 Min, Int128 Max)?>> _ranges = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Lazy<FSharpOption<ColumnStatistics>?>> _statistics = new(StringComparer.Ordinal);

    public FSharpOption<long>? EstimatedRows => IrOption.Some(batches.Sum(static b => (long)b.Length));

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column)
    {
        int index = schema.GetFieldIndex(column);
        if (index < 0 || !ColumnSample.Reads(schema.FieldsList[index].DataType)) return null;
        return _statistics.GetOrAdd(column, _ => new(() =>
        {
            using IDisposable? held = Hold();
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
            using IDisposable? held = Hold();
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

    public string Name => _name;

    /// <summary>The same table under another name.</summary>
    public MemoryBatchSource Named(string other)
    {
        MemoryBatchSource named = (MemoryBatchSource)MemberwiseClone();
        named._name = other;
        return named;
    }

    public IDisposable? Hold() => hold?.Invoke();

    public string? ValueName { get; init; }

    // (The engine computes with decimals of 128 bits alone: narrower ones are given so. That a column comes as a dictionary is how it is stored: to a query it is of the dictionary's values.)
    public LogicalSchema Schema { get; } = new(ListModule.OfSeq(schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(ValueTypes.ValueType(ArrowTypes.WithWideDecimals(f.DataType))), f.IsNullable))));

    public bool ChecksOrder => _order.Length > 0 && declaredOrder == DeclaredOrder.Check;

    public IBatchStream Open(SourceRead read)
    {
        if (read.InOrder && ChecksOrder)
        {
            LazyInitializer.EnsureInitialized(ref _outOfOrder, () => new(OutOfOrder));
            if (_outOfOrder.Value is { } wrong) throw new InvalidDataException(wrong);
        }
        return Wide(read.FromEnd ? new Backwards(Read(read.Columns), read.Columns, batches, read.SkipRows, read.MostRows ?? long.MaxValue) : new Batches(Read(read.Columns), read.Columns, batches, read.SkipRows));
    }

    public IBatchStream Open(IReadOnlyList<int> columns) => Wide(new Batches(Read(columns), columns, batches, 0));

    public bool ReadsFromEnd => true;

    // Whole batches from the start: a part of one is the engine's to pass over, which tells by the batch how much memory the rows it takes would hold.
    public long Skips(long rows, bool fromEnd)
    {
        if (fromEnd) return rows;
        long whole = 0;
        foreach (RecordBatch batch in batches)
        {
            if (batch.Length > rows - whole) break;
            whole += batch.Length;
        }
        return whole;
    }

    public long? ExactRows => batches.Sum(static b => (long)b.Length);

    private Schema Read(IReadOnlyList<int> columns) => new([.. columns.Select(c => schema.FieldsList[c])], null);

    private static IBatchStream Wide(IBatchStream rows) =>
        rows.Schema.FieldsList.Any(static f => !ReferenceEquals(ArrowTypes.WithWideDecimals(f.DataType), f.DataType)) ? new WideDecimals(rows) : rows;

    /// <summary>The batches of <paramref name="rows"/> with their decimals of 32 and 64 bits in 128.</summary>
    private sealed class WideDecimals(IBatchStream rows) : IBatchStream
    {
        public Schema Schema { get; } = new([.. rows.Schema.FieldsList.Select(static f => new Field(f.Name, ArrowTypes.WithWideDecimals(f.DataType), f.IsNullable, f.Metadata))], null);

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            if (rows.ReadNextRecordBatch(cancellationToken) is not { } batch) return null;
            var columns = new IArrowArray[batch.ColumnCount];
            int made = 0;
            try
            {
                for (; made < columns.Length; made++)
                {
                    // (By the type the batch's own column has, whatever the table says. What is converted is memory of its own; the rest is the batch's.)
                    IArrowArray own = batch.Column(made);
                    IArrowType wide = ArrowTypes.WithWideDecimals(own.Data.DataType);
                    if (ReferenceEquals(wide, own.Data.DataType)) columns[made] = own;
                    else if (ArrowWidening.TryCompile(own.Data.DataType, wide, default, Schema.FieldsList[made].Name, out ArrowConversion? conversion, out ArrowConversionError? error)) columns[made] = conversion.Convert(own);
                    else throw new NotSupportedException(error.Message);
                }
            }
            catch
            {
                for (int c = 0; c < made; c++)
                {
                    if (!ReferenceEquals(columns[c], batch.Column(c))) columns[c].Dispose();
                }
                batch.Dispose();
                throw;
            }
            for (int c = 0; c < columns.Length; c++)
            {
                if (!ReferenceEquals(columns[c], batch.Column(c))) batch.Column(c).Dispose();
            }
            return new(Schema, columns, batch.Length);
        }

        public void Dispose() => rows.Dispose();
    }

    /// <summary>The rows from the last to the first, turned round piece by piece as they are asked for, but for the last <paramref name="skip"/>, and no more of them than <paramref name="most"/>.</summary>
    private sealed class Backwards(Schema schema, IReadOnlyList<int> columns, IReadOnlyList<RecordBatch> batches, long skip, long most) : IBatchStream
    {
        private const int PieceRows = 65_536;

        private int _batch = batches.Count, _end; // the batch at hand, and its rows that are left
        private long _skip = skip, _left = most;

        public Schema Schema => schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            while (_end == 0 || _skip > 0)
            {
                if (_end == 0)
                {
                    if (_batch == 0) return null;
                    _end = batches[--_batch].Length;
                }
                int over = (int)Math.Min(_skip, _end);
                _end -= over;
                _skip -= over;
            }
            int rows = (int)Math.Min(Math.Min(PieceRows, _end), _left);
            if (rows == 0) return null;
            _end -= rows;
            _left -= rows;
            // (By the types the batch's own columns have: strings lie there as views, with offsets or as a dictionary, whatever the table says.)
            IArrowArray[] read = [.. columns.Select(batches[_batch].Column)];
            using RecordBatch piece = ArrowBatches.SliceShared(new Schema([.. read.Select((column, c) => new Field(schema.FieldsList[c].Name, column.Data.DataType, true))], null), read, _end, rows);
            return ArrowReverse.Reverse(piece);
        }

        public void Dispose()
        {
        }
    }

    /// <summary>The batches as they are, but for the first ones, which hold <paramref name="skip"/> rows together.</summary>
    private sealed class Batches(Schema schema, IReadOnlyList<int> columns, IReadOnlyList<RecordBatch> batches, long skip) : IBatchStream
    {
        private int _next;
        private long _skip = skip;

        public Schema Schema => schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            for (; _skip > 0 && _next < batches.Count; _next++) _skip -= batches[_next].Length;
            if (_next >= batches.Count) return null;
            RecordBatch batch = batches[_next++];
            // Shared slices hold the memory: the reader disposes them, the batch keeps its own.
            IArrowArray[] read = new IArrowArray[columns.Count];
            for (int c = 0; c < read.Length; c++) read[c] = batch.Column(columns[c]);
            return ArrowBatches.SliceShared(schema, read, 0, batch.Length);
        }

        public void Dispose()
        {
        }
    }
}
