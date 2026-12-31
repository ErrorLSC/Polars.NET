using System.ComponentModel;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Linq;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Database;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Collections;

namespace Kaminari;

/// <summary>
/// Rows held in memory, column by column, whose columns are known when the program runs: what a query gave (<see cref="Query.ToDataFrame"/>). It computes nothing itself: a query over it does
/// (<see cref="AsQuery"/>). With a type for its rows it is a <see cref="DataFrame{T}"/> (<see cref="As{T}"/>).
/// </summary>
/// <remarks>
/// A frame never changes, and may be read by several threads. Its columns lie outside of the managed heap; frames made of one another share them. <see cref="Dispose"/> frees them, once
/// no other frame and no running query needs them; a frame that nobody disposes is freed when it is collected, but the garbage collector does not see how much memory it holds: dispose large ones.
/// </remarks>
public sealed class DataFrame : IDisposable
{
    internal DataFrame(HeldRows rows) => (Rows, Schema) = (rows, new(rows.Schema));

    internal HeldRows Rows { get; }

    /// <summary>A frame of rows, copied: later changes of them do not reach it. A query's rows are read by running it, another frame's are shared.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct gives one column for each of its public readable properties; any other type one column named <c>value</c>.</typeparam>
    /// <exception cref="NotSupportedException">The type of the rows has no columns (one that contains itself), or the rows are those of a query the engine does not run as a whole.</exception>
    public static DataFrame<T> From<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IEnumerable<T> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows is DataFrame<T> frame) return frame.Share();
        if (rows is IQueryable<T> { Provider: QueryProvider } query) return query.ToDataFrame();
        RowsSource<T> table = new(rows);
        Schema schema = ArrowRowBuilder<T>.Schema;
        IBatchStream batches = table.Open(new SourceRead([.. Enumerable.Range(0, schema.FieldsList.Count)], Threads: EngineOptions.Default.Workers));
        return new(new(schema, DualMode.Sync(HeldRows.GatherAsync(batches, null, async: false, CancellationToken.None))), ArrowRowBuilder<T>.Columns, NullFolding.Nested, RowLayout.Members(typeof(T)) is null);
    }

    /// <summary>
    /// The rows of a database's reader, of the result set it stands at, read to their end: <c>DataFrame.FromReader(command.ExecuteReader())</c>. The reader stays the caller's, to go on to
    /// the next result set or to dispose. A name given to several columns takes <c>_1</c>, <c>_2</c>, as in SQL.
    /// </summary>
    /// <exception cref="ArgumentException">The reader has no columns.</exception>
    /// <exception cref="InvalidCastException">A value is not of its column's type.</exception>
    public static DataFrame FromReader(DbDataReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return DualMode.Sync(ForeignRows.OfReaderAsync(reader, async: false, CancellationToken.None));
    }

    /// <inheritdoc cref="FromReader"/>
    public static async Task<DataFrame> FromReaderAsync(DbDataReader reader, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return await ForeignRows.OfReaderAsync(reader, async: true, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The rows of Arrow's batches. They stay the caller's, to be disposed whenever: the frame shares their memory where that counts who needs it, and copies it where it does not.
    /// A name given to several columns takes <c>_1</c>, <c>_2</c>, as in SQL.
    /// </summary>
    /// <param name="schema">The columns, which every batch has.</param>
    /// <param name="batches">The rows.</param>
    /// <exception cref="ArgumentException">A batch has other columns.</exception>
    /// <exception cref="NotSupportedException">A column is of a type no frame holds (a union, runs of values, views of lists).</exception>
    public static DataFrame FromArrow(Schema schema, IEnumerable<RecordBatch> batches)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(batches);
        return ForeignRows.OfBatches(schema, batches);
    }

    /// <summary>The same of a stream of batches, read to its end; it stays the caller's to dispose. (There is no form that waits: Arrow's streams are awaited alone.)</summary>
    /// <exception cref="ArgumentException">A batch has other columns than the stream says.</exception>
    /// <exception cref="NotSupportedException">A column is of a type no frame holds (a union, runs of values, views of lists).</exception>
    public static Task<DataFrame> FromArrowAsync(IArrowArrayStream stream, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        return ForeignRows.OfStreamAsync(stream, cancellationToken);
    }

    /// <summary>Not to be called: files are read by <see cref="Query.ScanParquet(string, Kaminari.Seseragi.Files.Parquet.ParquetDatasetOptions, string)"/> and its like.</summary>
    [Obsolete(TextIsNoRows, error: true), EditorBrowsable(EditorBrowsableState.Never)]
    public static DataFrame From(string path) => throw new NotSupportedException(TextIsNoRows);

    private const string TextIsNoRows = "A text is no rows. Files are read by their format: Query.ScanParquet(path).ToDataFrame(), ScanCsv(path), ScanJson(path), ... Where its characters are the rows, name their type: <char>.";

    /// <summary>The columns: their names and types.</summary>
    public TableSchema Schema { get; }

    /// <summary>How many rows there are.</summary>
    public long RowCount => Rows.Count;

    /// <summary>How many columns there are.</summary>
    public int ColumnCount => Schema.Count;

    /// <summary>How many rows have no value in a column.</summary>
    /// <param name="name">The column's name, found as <see cref="TableSchema"/> finds it.</param>
    /// <exception cref="KeyNotFoundException">There is no such column.</exception>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public long NullCount(string name) => Rows.NullCount(Schema.IndexOf(name));

    /// <summary>What the columns hold, a row for each: how many values and nulls, how many different values, the least, the greatest and the mean.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public DataFrame<ColumnSummary> Summarize() => DualMode.Sync(Summary.OfAsync(AsQuery(), Schema, async: false, CancellationToken.None));

    /// <summary>
    /// Writes the rows to the console as a table: the first and the last of them, below their columns' names and types. Where it is wider than the console, long values are cut and
    /// columns in the middle left out.
    /// </summary>
    /// <param name="rows">How many rows to show at most.</param>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public void Show(int rows = FrameText.Rows) => Console.WriteLine(FrameText.Of(Rows, Schema, null, rows, FrameText.ConsoleWidth()));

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
    public string ToString(int rows) => FrameText.Of(Rows, Schema, null, rows);

    /// <summary>
    /// The same rows as objects of <typeparamref name="T"/>, whose members find their columns as <see cref="Query.As{T}"/> says; columns no member names are left out. What the types
    /// have alike is shared, not copied.
    /// </summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted, or one value where there is one column.</typeparam>
    /// <exception cref="ArgumentException">A member has no column, or one whose values it cannot hold.</exception>
    /// <exception cref="OverflowException">A number is beyond the range of its member.</exception>
    /// <exception cref="InvalidOperationException">A member that holds no null would get one.</exception>
    public DataFrame<T> As<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>() => Of(AsQuery().As<T>(), null, Schema.Count == 1 ? Schema[0].Name : null);

    /// <summary>
    /// The values of a column, under its name: <c>df.Column&lt;decimal&gt;("price")[0]</c>. A column of records is read as objects of a type whose members name their fields, one of lists as an array.
    /// </summary>
    /// <typeparam name="T">The type of the values; a nullable one where there are nulls.</typeparam>
    /// <param name="name">The column's name, found as <see cref="TableSchema"/> finds it.</param>
    /// <exception cref="KeyNotFoundException">There is no such column.</exception>
    /// <exception cref="ArgumentException">The type cannot hold the column's values.</exception>
    /// <exception cref="OverflowException">A number is beyond the range of the type.</exception>
    /// <exception cref="InvalidOperationException">There is a null, and the type holds none.</exception>
    public DataFrame<T> Column<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string name)
    {
        Field field = Rows.Schema.FieldsList[Schema.IndexOf(name)];
        ScalarExpr column = ScalarExpr.NewColumn(field.Name);
        bool isRecord = field.DataType is StructType && RowLayout.Members(typeof(T)) is not null;
        // (A record's fields as columns, for its members to find them; where the record is null all of them are.)
        Tuple<string, ScalarExpr>[] columns = isRecord
            ? [.. ((StructType)field.DataType).Fields.Select(f => Tuple.Create(f.Name, ScalarExpr.NewFunction(ScalarFunction.StructFieldByName,
                ListModule.OfArray([column, ScalarExpr.NewLiteral(LiteralValue.NewString(f.Name))]), LogicalType.NewArrow(f.DataType))))]
            : [Tuple.Create(field.Name, column)];
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), Rows.Table.Schema), ListModule.OfSeq(columns));
        Query query = new(SqlFrontend.Table(field.Name, plan, [SourceBinding.NewTable(Rows.Table)]));
        return Of(query.As<T>(), isRecord ? NullFolding.All : null, field.Name);
    }

    /// <summary>A query over the rows, to be added to a catalog for SQL, written to a file, or gone on with in LINQ (<see cref="Query.As{T}"/>).</summary>
    /// <param name="sortedBy">The order the rows are known to come in: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="ArgumentException"><paramref name="sortedBy"/> is more than an order by columns.</exception>
    public Query AsQuery(string? sortedBy = null) => Query.Of(Rows.Table, sortedBy);

    /// <summary>The rows as Arrow's batches, in their order, for the caller to dispose: they share the frame's memory, and outlive it. Their columns are those of <see cref="ToArrowStream"/>.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public RecordBatch[] ToArrow()
    {
        using HandedStream stream = new(Rows.Schema, Rows.Read());
        List<RecordBatch> batches = [];
        try
        {
            while (stream.ReadNextRecordBatch() is { } batch) batches.Add(batch);
            return [.. batches];
        }
        catch
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The rows as a stream of Arrow's batches, for what reads one (Flight, ADBC, the C interface). The caller disposes the stream and each batch, which shares the frame's memory and
    /// outlives both.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public IArrowArrayStream ToArrowStream() => new HandedStream(Rows.Schema, Rows.Read());

    /// <summary>
    /// The rows one after another, read by the names and the places of their columns, by whatever reads a database (Dapper, <c>SqlBulkCopy</c>, <c>DataTable.Load</c>). The caller disposes
    /// the reader, which holds the rows until then.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public DbDataReader ToDataReader()
    {
        IBatchStream rows = Rows.Read();
        return DualMode.Sync(new ArrowToDbStream(Rows.Schema, rows.ReadAsync, rows).StartAsync(async: false, CancellationToken.None));
    }

    private DataFrame<T> Of<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Query<T> query, NullFolding? folding, string? only)
    {
        using IDisposable held = Rows.Hold();
        try
        {
            return DualMode.Sync(query.CollectAsync(folding, only, async: false, CancellationToken.None));
        }
        catch (OverflowException e) when (FrameColumns.Beyond<T>(Rows, only, e) is { } beyond)
        {
            throw beyond;
        }
    }

    /// <summary>Lets go of the rows. Queries that run read them to their end; those that begin later fail.</summary>
    public void Dispose() => Rows.Dispose();
}
