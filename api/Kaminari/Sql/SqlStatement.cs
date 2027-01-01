using Kaminari.Samidare;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sql;

/// <summary>
/// A statement of a text (<see cref="SqlCatalog.Statements(string, ReadOnlySpan{ValueTuple{string, object}})"/>), not run yet. It finds the tables there are when it is: those that the statements before it made.
/// </summary>
public sealed class SqlStatement
{
    private readonly SqlCatalog _catalog;
    private readonly SqlStatementText _read;

    internal SqlStatement(SqlCatalog catalog, SqlStatementText read) => (_catalog, _read) = (catalog, read);

    /// <summary>The statement as it is written, without the <c>;</c>.</summary>
    public string Text => _read.Text.Substring(_read.Span.Start, _read.Span.Length);

    /// <summary>The line of the whole text it begins in, from 1.</summary>
    public int Line => _read.Line;

    /// <summary>Whether it gives rows (<c>SELECT</c>, <c>SHOW TABLES</c>, <c>DESCRIBE</c>, <c>EXPLAIN</c>), which <see cref="Query"/> is for; any other is run by <see cref="Execute"/>.</summary>
    public bool GivesRows => _read.GivesRows;

    /// <summary>The query it is, over the tables there are now; the rows are read each time that runs, as they are now, whatever is run later.</summary>
    /// <exception cref="InvalidOperationException">It gives no rows.</exception>
    /// <inheritdoc cref="SqlCatalog.Query(string, ReadOnlySpan{ValueTuple{string, object}})" path="/exception[@cref='T:Kaminari.Samidare.Sql.SqlException']"/>
    public Query Query() => DualMode.Sync(QueryAsync(false, CancellationToken.None));

    /// <inheritdoc cref="Query"/>
    public Task<Query> QueryAsync(CancellationToken cancellationToken = default) => QueryAsync(true, cancellationToken).AsTask();

    /// <summary>Runs it, whole or not at all.</summary>
    /// <returns>How many rows were written, inserted, updated or deleted, as <see cref="SqlCatalog.Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/> gives them.</returns>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">It gives rows, is none over the tables there are, or a row may not be there as it would be: the message shows the place in the whole text.</exception>
    /// <inheritdoc cref="SqlCatalog.Execute(string, ReadOnlySpan{ValueTuple{string, object}})" path="/exception[@cref='T:System.NotSupportedException' or @cref='T:System.IO.IOException']"/>
    public long Execute() => DualMode.Sync(ExecuteAsync(false, CancellationToken.None));

    /// <inheritdoc cref="Execute"/>
    public Task<long> ExecuteAsync(CancellationToken cancellationToken = default) => ExecuteAsync(true, cancellationToken).AsTask();

    /// <summary>The statement as it is written.</summary>
    public override string ToString() => Text;

    private ValueTask<Query> QueryAsync(bool async, CancellationToken cancellationToken) =>
        GivesRows ? _catalog.QueryAsync(_read, async, cancellationToken) : throw new InvalidOperationException($"The statement in line {Line} gives no rows: run it with Execute(). GivesRows tells the two apart.");

    private ValueTask<long> ExecuteAsync(bool async, CancellationToken cancellationToken)
    {
        EnsureIsRun("Execute");
        return RunAsync(async, cancellationToken);
    }

    /// <exception cref="Kaminari.Samidare.Sql.SqlException">It gives rows.</exception>
    internal void EnsureIsRun(string by)
    {
        if (GivesRows) throw _read.Error(_read.Span, $"This statement gives rows, and {by} reads none", "Take the statements one by one: foreach (var s in catalog.Statements(sql)) { if (s.GivesRows) s.Query().Show(); else s.Execute(); }");
    }

    internal ValueTask<long> RunAsync(bool async, CancellationToken cancellationToken) => _catalog.RunAsync(_read, async, cancellationToken);
}
