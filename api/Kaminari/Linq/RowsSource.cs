using System.Collections;
using System.Reflection;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Linq;

/// <summary>
/// The rows of an enumerable as a table the engine reads. Nothing is enumerated before a run reads: each read of the table
/// by a run takes an enumerator of its own (a query that reads the table twice enumerates twice, perhaps at the same time),
/// and a batch is made of the next rows as the engine asks for one, on whichever of its threads reads. The enumerator is
/// disposed when the run ends, also where it ends before the rows do (a limit, a failure, an enumeration given up).
/// What the enumerable throws is the run's failure, as it is. An array or a list is not enumerated but read by several threads at once, a
/// batch each (<see cref="HeldReader"/>). Of a row only the members a run needs are read.
/// </summary>
/// <param name="rows">The rows.</param>
/// <param name="batchRows">The rows of a batch.</param>
internal sealed class RowsSource<T>(IEnumerable<T> rows, int batchRows = RowsSource.BatchRows) : IBatchSource, ISourceStatistics
{
    // The columns of the row type; one that has none is refused here, as the NotSupportedException it is.
    private readonly Schema _columns = ArrowRowBuilder<T>.Schema;

    public string Name => typeof(T).Name;

    public LogicalSchema Schema => field ??=
        new(ListModule.OfSeq(_columns.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    /// <summary>The count of a collection that knows it; an enumerable that would have to be enumerated says nothing.</summary>
    public FSharpOption<long>? EstimatedRows => rows.TryGetNonEnumeratedCount(out int count) ? FSharpOption<long>.Some(count) : null;

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public IBatchStream Open(SourceRead read)
    {
        Schema schema = new([.. read.Columns.Select(c => _columns.FieldsList[c])], null);
        return rows is T[] || rows.GetType() == typeof(List<T>)
            ? new HeldReader(rows, new(schema, read.Columns), batchRows, Math.Max(1, read.Threads))
            : new Reader(rows, new(schema, read.Columns), batchRows);
    }

    /// <summary>Makes batches of the columns asked for, one after another: the other members are not read, where that can be.</summary>
    private sealed class BatchMaker(Schema schema, IReadOnlyList<int> columns) : IDisposable
    {
        // Of no column nothing is built. Where a builder of some cannot be, one of all, whose columns are then picked.
        private readonly ArrowRowBuilder<T>? _part = columns.Count > 0 ? ArrowRowBuilder<T>.OfColumns(columns) : null;
        private ArrowRowBuilder<T>? _whole;
        private int _rows;

        public Schema Schema => schema;

        public BatchMaker Another() => new(schema, columns);

        private ArrowRowBuilder<T>? Builder => columns.Count == 0 ? null : _part ?? (_whole ??= new());

        public void Append(T row)
        {
            if (Builder is { } builder) builder.Append(row);
            else ArrowRowBuilder<T>.ThrowIfMissing(row, _rows);
            _rows++;
        }

        public void Append(ReadOnlySpan<T> rows)
        {
            if (Builder is { } builder)
            {
                builder.Reserve(rows.Length);
                builder.AppendRange(rows);
            }
            else if (!typeof(T).IsValueType)
            {
                for (int row = 0; row < rows.Length; row++) ArrowRowBuilder<T>.ThrowIfMissing(rows[row], row);
            }
            _rows += rows.Length;
        }

        /// <summary>The rows since the last batch as one.</summary>
        public RecordBatch Export()
        {
            int rows = _rows;
            _rows = 0;
            if (columns.Count == 0) return new(schema, [], rows);
            if (_part is not null) return _part.ExportBatch();
            // A batch's memory is one: the columns picked hold all of it while one of them lives.
            using RecordBatch whole = _whole!.ExportBatch();
            return ArrowBatches.SliceShared(schema, [.. columns.Select(whole.Column)], 0, whole.Length);
        }

        public void Dispose()
        {
            _part?.Dispose();
            _whole?.Dispose();
        }
    }

    /// <summary>The rows of an enumerable, by the one thread that reads.</summary>
    private sealed class Reader(IEnumerable<T> rows, BatchMaker maker, int batchRows) : IBatchStream
    {
        private IEnumerator<T>? _rows;
        private bool _ended;

        public Schema Schema => maker.Schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            if (_ended) return null;
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                _rows ??= rows.GetEnumerator();
                int count = 0;
                while (count < batchRows && _rows.MoveNext())
                {
                    maker.Append(_rows.Current);
                    count++;
                }
                if (count > 0) return maker.Export();
                _ended = true;
                return null;
            }
            catch
            {
                _ended = true;
                throw;
            }
        }

        public void Dispose()
        {
            _ended = true;
            try
            {
                // (The enumerator's own failure to let go is the caller's to see; the builder's memory is freed all the same.)
                _rows?.Dispose();
            }
            finally
            {
                _rows = null;
                maker.Dispose();
            }
        }
    }

    /// <summary>
    /// The rows of an array or a list, several batches at once by as many threads as the query runs on: one at first, then twice as many
    /// each time, so that few are made for a query that ends early. They are given in order, and a row that fails does so in its place.
    /// </summary>
    private sealed class HeldReader(IEnumerable<T> rows, BatchMaker maker, int batchRows, int threads) : IBatchStream
    {
        private readonly List<BatchMaker> _makers = [maker];
        private readonly Queue<(RecordBatch? Batch, ExceptionDispatchInfo? Failure)> _ready = [];
        private IEnumerator<T>? _unchanged; // of a list: says so where the list was changed since
        private int _count = -1, _next, _atOnce = 1;

        public Schema Schema => maker.Schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_count < 0)
            {
                _count = Rows.Length;
                if (rows is List<T> list) _unchanged = list.GetEnumerator();
            }
            if (_ready.Count == 0)
            {
                if (_next == _count) return null;
                Make();
            }
            var (batch, failure) = _ready.Dequeue();
            if (failure is null) return batch;
            // Nothing comes after a failure.
            Clear();
            _next = _count;
            failure.Throw();
            return null;
        }

        private ReadOnlySpan<T> Rows => rows is T[] array ? array : CollectionsMarshal.AsSpan((List<T>)rows);

        private void Make()
        {
            int first = _next, batches = (int)Math.Min(_atOnce, ((long)_count - first + batchRows - 1) / batchRows);
            while (_makers.Count < batches) _makers.Add(maker.Another());
            var made = new (RecordBatch?, ExceptionDispatchInfo?)[batches];
            WorkGroup.For(0, batches, batches, b =>
            {
                try
                {
                    int start = first + b * batchRows;
                    _makers[b].Append(Rows.Slice(start, Math.Min(batchRows, _count - start)));
                    made[b] = (_makers[b].Export(), null);
                }
                catch (Exception e)
                {
                    made[b] = (null, ExceptionDispatchInfo.Capture(e));
                }
            });
            foreach (var one in made) _ready.Enqueue(one);
            _next = (int)Math.Min(_count, first + (long)batches * batchRows);
            _atOnce = Math.Min(threads, 2 * _atOnce);
            try
            {
                _unchanged?.MoveNext();
            }
            catch
            {
                Clear();
                _next = _count;
                throw;
            }
        }

        private void Clear()
        {
            while (_ready.TryDequeue(out var one)) one.Batch?.Dispose();
        }

        public void Dispose()
        {
            _next = _count = Math.Max(0, _count);
            Clear();
            foreach (BatchMaker one in _makers) one.Dispose();
        }
    }
}

internal static class RowsSource
{
    /// <summary>The rows of a batch: a morsel of the engine's.</summary>
    public const int BatchRows = 65536;

    /// <summary>The table of rows of a type known only as the query is compiled (a collection a query joins or concatenates).</summary>
    /// <exception cref="NotSupportedException">The type of the rows has no columns.</exception>
    public static IBatchSource Of(IEnumerable rows, Type rowType)
    {
        try
        {
            return (IBatchSource)Activator.CreateInstance(typeof(RowsSource<>).MakeGenericType(rowType), [Typed(rows, rowType), BatchRows])!;
        }
        catch (TargetInvocationException e) when (e.InnerException is { } inner)
        {
            ExceptionDispatchInfo.Capture(inner).Throw();
            throw;
        }
    }

    /// <summary>The type of the rows of a collection; null for a string, or what is none.</summary>
    public static Type? RowType(object value) => value is string ? null : ClrTypeHelper.TryGetEnumerableElementType(value.GetType());

    // The rows as an enumerable of their type: a collection of another element type (object[], a base class) is read through a cast.
    private static object Typed(IEnumerable rows, Type rowType) =>
        typeof(IEnumerable<>).MakeGenericType(rowType).IsInstanceOfType(rows)
            ? rows
            : typeof(Enumerable).GetMethod(nameof(Enumerable.Cast))!.MakeGenericMethod(rowType).Invoke(null, [rows])!;
}
