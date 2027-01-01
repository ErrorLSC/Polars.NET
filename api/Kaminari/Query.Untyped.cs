using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Linq;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Database;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Collections;

namespace Kaminari;

public sealed partial class Query
{
    private readonly PlannedTable _table;
    private readonly Lazy<CompiledQuery> _compiled;

    internal Query(PlannedTable table)
    {
        _table = table;
        _compiled = new(Compile);
    }

    /// <summary>The time now() is, for queries that are one statement together; null: that of each run.</summary>
    internal DateTimeOffset? Now { get; init; }

    /// <summary>The query as a table of its plan, for the queries that read it.</summary>
    internal PlannedTable Table => _table;

    /// <summary>The columns of the rows: their names and types, as the engine gives them (texts as views). Nothing is read for it but what plans the query.</summary>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public TableSchema Schema => field ??= new(Declared(_compiled.Value));

    // The columns, those that are never null said so. (What writes rows elsewhere takes the engine's own, which says of every column that it may be: whether a file's column is REQUIRED would hang on how the query is written.)
    private Schema Declared(CompiledQuery query) =>
        new([.. query.Schema.FieldsList.Select(f => _table.Schema.TryFindField(f.Name)?.Value is { Nullable: false } ? new Field(f.Name, f.DataType, false, f.Metadata) : f)], query.Schema.Metadata);

    /// <summary>
    /// The same rows as objects of <typeparamref name="T"/>, to go on in LINQ: the steps that follow and the query are planned as one, so that a filter still reaches the files.
    /// Its members find their columns as those of <c>Scan...&lt;T&gt;</c> do (<see cref="Query"/>): by name, in any case and with or without underscores, a <c>long</c> into an <c>int</c> with
    /// each value checked; columns no member names are left out. A type that is one value (<c>long</c>, <c>string</c>) takes the only column,
    /// and a tuple (<c>(string Shop, decimal Total)</c>) all of them by their places.
    /// </summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <exception cref="ArgumentException">A member has no column, or one whose values it cannot hold.</exception>
    public Query<T> As<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>()
    {
        Schema columns = new([.. _table.Schema.Fields.Select(static f => new Field(f.Name, ArrowOf(f), f.Nullable))], null);
        LogicalPlan plan = LogicalPlan.NewProject(
            LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), _table.Schema), ListModule.OfSeq(MemberColumns.Project(typeof(T), MemberColumns.Of<T>(), columns)));
        return new(new QueryProvider(SqlFrontend.Table(ClrTypeHelper.NameOf(typeof(T)), plan, [SourceBinding.NewTable(_table)]), null), null);

        static Apache.Arrow.Types.IArrowType ArrowOf(LogicalField field) =>
            LogicalTypes.tryArrow(field.DataType)?.Value ?? throw new NotSupportedException($"The column '{field.Name}' is of the type {field.DataType.Display}, which no member reads: CAST it in the query.");
    }

    /// <summary>Runs the query: its rows as objects, whose members find their columns as <see cref="As{T}"/> says.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted, or one value where there is one column.</typeparam>
    /// <exception cref="ArgumentException">A member has no column, or one whose values it cannot hold.</exception>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public List<T> ToList<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>() => DualMode.Sync(((IBoundQuery)As<T>()).ListAsync<T>(async: false, CancellationToken.None));

    /// <inheritdoc cref="ToList{T}"/>
    public async Task<List<T>> ToListAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(CancellationToken cancellationToken = default) => await ((IBoundQuery)As<T>()).ListAsync<T>(async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query: its rows in memory, column by column, for the caller to keep and to query again.</summary>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public DataFrame ToDataFrame() => DualMode.Sync(CollectAsync(async: false, CancellationToken.None));

    /// <inheritdoc cref="ToDataFrame"/>
    public async Task<DataFrame> ToDataFrameAsync(CancellationToken cancellationToken = default) => await CollectAsync(async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Reads the query's rows once, all of them, and says what their columns hold, a row for each: how many values and nulls, how many different values, the least, the greatest and the mean.</summary>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public DataFrame<ColumnSummary> Summarize() => DualMode.Sync(Summary.OfAsync(this, Schema, async: false, CancellationToken.None));

    /// <inheritdoc cref="Summarize"/>
    public async Task<DataFrame<ColumnSummary>> SummarizeAsync(CancellationToken cancellationToken = default) => await Summary.OfAsync(this, Schema, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query for its first rows, and writes them to the console as a table, below their columns' names and types: no more is read than they need. Where it is wider than the
    /// console, long values are cut and columns in the middle left out.
    /// </summary>
    /// <param name="rows">How many rows to show at most.</param>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public void Show(int rows = FrameText.Rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        // (One more tells whether there are more.)
        LogicalPlan plan = LogicalPlan.NewLimit(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), _table.Schema), 0, (uint)rows + 1);
        using DataFrame first = new Query(SqlFrontend.Table(_table.Name, plan, [SourceBinding.NewTable(_table)])).ToDataFrame();
        Console.WriteLine(FrameText.Of(first.Rows, first.Schema, null, rows, FrameText.ConsoleWidth(), areFirst: true));
    }

    /// <summary>
    /// How the engine runs the query, as text, a line for each step beneath the one that takes its rows: the joins in their order, and of each table the columns that are read and the filter its files are read by.
    /// Nothing is run. It is for people to read: the text is no format, and another version may write it otherwise.
    /// </summary>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public string Explain() => PlanRun.Explain(Planned());

    internal async ValueTask<DataFrame> CollectAsync(bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        CompiledQuery query = Current();
        Schema schema = Declared(query);
        HeldRows rows = new(schema, await HeldRows.GatherAsync(query.Execute(), null, async, cancellationToken).ConfigureAwait(false));
        if (schema.FieldsList.Zip(rows.Schema.FieldsList).FirstOrDefault(static f => f.First.IsNullable != f.Second.IsNullable).First is not { } wrong) return new(rows);
        rows.Dispose();
        throw new InvalidOperationException($"The column '{wrong.Name}' has a null, where the query was planned as one that gives none there: this is a fault of the engine's, please report the query.");
    }

    // The query as it is to run now: now() is the time of the run.
    private CompiledQuery Current() => _compiled is { IsValueCreated: true, Value.ReadsClock: true } ? Compile() : _compiled.Value;

    /// <summary>
    /// Runs the query: its rows one after another, read by the names and the places of their columns, by whatever reads a database (Dapper, <c>SqlBulkCopy</c>, <c>DataTable.Load</c>).
    /// The caller disposes the reader, and the run ends there.
    /// </summary>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public DbDataReader ToDataReader() => DualMode.Sync(ReaderAsync(async: false, CancellationToken.None));

    /// <inheritdoc cref="ToDataReader"/>
    public async Task<DbDataReader> ToDataReaderAsync(CancellationToken cancellationToken = default) => await ReaderAsync(async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query: its rows as a stream of Arrow's batches, worked out as they are read and never all in memory, for what reads one (ADBC, Flight, the C interface). The caller disposes
    /// each batch, and the stream: the run ends there.
    /// </summary>
    /// <exception cref="NotSupportedException">The engine does not run the query as a whole.</exception>
    public IArrowArrayStream ToArrowStream()
    {
        CompiledQuery query = Current();
        return new HandedStream(query.Schema, query.Execute());
    }

    /// <summary>The query compiled, as it is to run now: its rows as the engine gives them, batch by batch.</summary>
    internal CompiledQuery Execution => Current();

    internal async ValueTask<DbDataReader> ReaderAsync(bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        CompiledQuery query = Current();
        IBatchStream rows = query.Execute();
        ArrowToDbStream reader = new(query.Schema, rows.ReadAsync, rows);
        try
        {
            return await reader.StartAsync(async, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await reader.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>The query's plan, for its rows to be handed on as columns.</summary>
    internal PlannedRows Planned()
    {
        var (plan, inOrder) = SqlFrontend.Optimize(_table, EngineBackend.Instance);
        return new(plan, _table.Sources, inOrder, null, null, null);
    }

    private CompiledQuery Compile()
    {
        var (plan, inOrder) = SqlFrontend.Optimize(_table, EngineBackend.Instance);
        try
        {
            return PlanRun.Create(plan, _table.Sources, Now is null ? null : EngineOptions.Default with { Now = Now }, inOrder);
        }
        catch (UnsupportedPlanException refused)
        {
            throw Refusals.Untyped(refused.Parts);
        }
    }
}
