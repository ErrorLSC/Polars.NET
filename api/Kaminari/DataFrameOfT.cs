using System.Collections;
using System.Data.Common;
using System.Linq.Expressions;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sql;

namespace Kaminari;

/// <summary>
/// Rows held in memory, column by column, each read as a <typeparamref name="T"/>: <c>DataFrame.From(orders)</c>, or what a query gave (<c>query.ToDataFrame()</c>). One of <c>double</c> is a
/// single column, which keeps its name. LINQ's steps over it (<c>df.Where(o => o.Paid)</c>) are a query the managed engine runs; <c>foreach</c>, the indexer, <see cref="ToList"/> and <see cref="ToArray"/> read
/// the rows as they are.
/// </summary>
/// <remarks>
/// A frame never changes: a row is a new object each time it is read, and changing it does not reach the frame. It may be read by several threads. Its columns lie outside of the
/// managed heap; frames made of one another share them. <see cref="Dispose"/> frees them, once no other frame and no running query needs them; a frame that nobody disposes is freed when it is
/// collected, but the garbage collector does not see how much memory it holds: dispose large ones.
/// </remarks>
public sealed class DataFrame<T> : IQueryable<T>, IRootQuery, IDisposable
{
    private readonly HeldRows _rows;
    private readonly IReadOnlyList<RowNode>? _nodes;
    private readonly NullFolding _folding;
    private readonly bool _areValues;
    private Opened? _opened; // the batch a row was last asked for of, taken while one is read

    /// <param name="rows">The rows, taken over.</param>
    /// <param name="nodes">How the members are laid out, column by column.</param>
    /// <param name="folding">Which rows of nulls alone are missing objects.</param>
    /// <param name="areValues">Whether the rows are one value each, whose one column may have any name.</param>
    internal DataFrame(HeldRows rows, IReadOnlyList<RowNode>? nodes, NullFolding folding, bool areValues)
    {
        (_rows, _nodes, _folding, _areValues) = (rows, nodes, folding, areValues);
        Table = areValues ? rows.ValueTable() : rows.Table;
        Schema = new(rows.Schema, nodes);
        Query = new(new QueryProvider(Table, null), null);
    }

    /// <summary>The rows as a query without a step.</summary>
    internal Query<T> Query { get; }

    /// <summary>The rows as a table of the engine's, for LINQ.</summary>
    internal IBatchSource Table { get; }

    /// <summary>The columns: their names and types.</summary>
    public TableSchema Schema { get; }

    /// <summary>How many rows there are.</summary>
    public long RowCount => _rows.Count;

    /// <summary>How many columns there are.</summary>
    public int ColumnCount => Schema.Count;

    /// <summary>How many rows have no value in a column.</summary>
    /// <param name="name">The column's name, found as <see cref="TableSchema"/> finds it.</param>
    /// <exception cref="KeyNotFoundException">There is no such column.</exception>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public long NullCount(string name) => _rows.NullCount(Schema.IndexOf(name));

    /// <summary>
    /// Writes the rows to the console as a table: the first and the last of them, below their columns' names and types. Where it is wider than the console, long values are cut and
    /// columns in the middle left out.
    /// </summary>
    /// <param name="rows">How many rows to show at most.</param>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public void Show(int rows = FrameText.Rows) => Console.WriteLine(FrameText.Of(_rows, Schema, _nodes, rows, FrameText.ConsoleWidth()));

    /// <summary>The table <see cref="Show"/> writes, 120 characters wide at most, with 10 rows; of a disposed frame how large it was.</summary>
    public override string ToString()
    {
        try
        {
            return ToString(FrameText.Rows);
        }
        catch (ObjectDisposedException)
        {
            return $"A disposed frame of {RowCount} rows and {ColumnCount} columns";
        }
    }

    /// <summary>The table <see cref="Show"/> writes, 120 characters wide at most.</summary>
    /// <param name="rows">How many rows to show at most.</param>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public string ToString(int rows) => FrameText.Of(_rows, Schema, _nodes, rows);

    /// <summary>A row by its place, from 0.</summary>
    /// <exception cref="ArgumentOutOfRangeException">There is no such row.</exception>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public T this[long row]
    {
        get
        {
            using IDisposable held = _rows.Hold();
            var (batch, at) = _rows.Find(row);
            Opened? opened = Interlocked.Exchange(ref _opened, null);
            if (opened?.Batch != batch)
            {
                opened?.Rows.Dispose();
                opened = new(batch, RowReader<T>.Open(_rows[batch], _folding, owned: false));
            }
            try
            {
                return opened.Rows.ReadRow(at);
            }
            catch (InvalidOperationException e) when (RowNull.At(e, _rows.Before(batch)) is { } failure)
            {
                throw failure;
            }
            finally
            {
                Interlocked.Exchange(ref _opened, opened)?.Rows.Dispose();
            }
        }
    }

    /// <inheritdoc cref="this[long]"/>
    public T this[int row] => this[(long)row]; // (A number would else be as good an Index as a long.)

    /// <summary>A row by its place, from the start or the end: <c>df[^1]</c> is the last one.</summary>
    /// <exception cref="ArgumentOutOfRangeException">There is no such row.</exception>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public T this[Index row] => this[row.IsFromEnd ? RowCount - row.Value : row.Value];

    /// <summary>The rows one after another, read as they are asked for.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public IEnumerator<T> GetEnumerator()
    {
        // (That the frame was disposed is told here, not as the first row is asked for.)
        _rows.Hold().Dispose();
        return PlanRun.Rows<T>(_rows.Read, new(_folding)).GetEnumerator();
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>All rows in a list.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public List<T> ToList() => DualMode.Sync(PlanRun.ListAsync<T>(_rows.Read(), new(_folding), int.MaxValue, async: false, CancellationToken.None, checked((int)RowCount)));

    /// <summary>All rows in an array.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public T[] ToArray() => [.. ToList()];

    /// <summary>The same rows without their type, as SQL gives them. What the types have alike is shared, not copied.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public DataFrame AsUntyped() =>
        // (A Guid's bytes lie as .NET has them, those of SQL's UUID big end first.)
        _nodes is not null && Uuids.Of(_rows.Table, _nodes.Zip(Schema).ToDictionary(static c => c.Second.Name, static c => c.First)) is PlannedTable turned ? new Query(turned).ToDataFrame() : new(_rows.Share());

    /// <inheritdoc cref="DataFrame.ToArrow"/>
    public RecordBatch[] ToArrow()
    {
        using DataFrame rows = AsUntyped();
        return rows.ToArrow();
    }

    /// <inheritdoc cref="DataFrame.ToArrowStream"/>
    public IArrowArrayStream ToArrowStream()
    {
        using DataFrame rows = AsUntyped();
        return rows.ToArrowStream();
    }

    /// <inheritdoc cref="DataFrame.ToDataReader"/>
    public DbDataReader ToDataReader()
    {
        using DataFrame rows = AsUntyped();
        return rows.ToDataReader();
    }

    /// <summary>The same rows for another to dispose.</summary>
    internal DataFrame<T> Share() => new(_rows.Share(), _nodes, _folding, _areValues);

    Type IQueryable.ElementType => typeof(T);

    Expression IQueryable.Expression => ((IQueryable)Query).Expression;

    IQueryProvider IQueryable.Provider => ((IQueryable)Query).Provider;

    ILogicalTableSource? IRootQuery.Root => Table;

    /// <summary>The rows, the first of a query's, as a table for the console.</summary>
    internal string FirstAsText(int most) => FrameText.Of(_rows, Schema, _nodes, most, FrameText.ConsoleWidth(), areFirst: true);

    /// <summary>Lets go of the rows. Queries that run read them to their end; those that begin later fail.</summary>
    public void Dispose()
    {
        // (Values of rows read that point into the batch are kept by its cursor.)
        Interlocked.Exchange(ref _opened, null)?.Rows.Dispose();
        _rows.Dispose();
    }

    private sealed record Opened(int Batch, ArrowBatchCursor<T> Rows);
}
