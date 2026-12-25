using System.Collections;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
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
/// What the enumerable throws is the run's failure, as it is.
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

    public IBatchStream Open(IReadOnlyList<int> columns) => new Reader(rows, new Schema([.. columns.Select(c => _columns.FieldsList[c])], null), columns, batchRows);

    private sealed class Reader(IEnumerable<T> rows, Schema schema, IReadOnlyList<int> columns, int batchRows) : IBatchStream
    {
        private readonly ArrowRowBuilder<T> _builder = new();
        private IEnumerator<T>? _rows;
        private bool _ended;

        public Schema Schema => schema;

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
                    _builder.Append(_rows.Current);
                    count++;
                }
                if (count == 0)
                {
                    _ended = true;
                    return null;
                }
                // The builder lays out every member, and a batch's memory is one: the slices of the columns asked for hold all of it
                // while one of them lives.
                using RecordBatch whole = _builder.ExportBatch();
                return ArrowBatches.SliceShared(schema, [.. columns.Select(whole.Column)], 0, whole.Length);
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
                _builder.Dispose();
            }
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
