using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Text;
using FoundTables = System.Collections.Concurrent.ConcurrentDictionary<(object? Catalog, string Key), Kaminari.Samidare.IR.ILogicalTableSource>;
using Kernel = Kaminari.Samidare.Sql;

namespace Kaminari.Sql;

/// <summary>
/// The tables SQL queries read, by name: files, rows in memory, LINQ queries and other SQL queries, all run by the managed engine; the tables and views that SQL makes; and the functions of .NET code they call.
/// <code>
/// SqlCatalog catalog = new();
/// catalog.Add("sales", Query.ScanParquet("sales/*.parquet"));
/// List&lt;ShopTotal&gt; totals = catalog.Query("SELECT shop, sum(amount) AS total FROM sales WHERE day >= @from GROUP BY shop", ("from", day)).ToList&lt;ShopTotal&gt;();
/// </code>
/// </summary>
/// <remarks>
/// A query added with steps is a view: its steps and those of the query that reads it are planned as one, and it runs as they do. An order its rows were given counts for its own limit alone:
/// which order a query's rows come in its own <c>ORDER BY</c> says. A catalog may be read by several threads, and changed by one while no other uses it: by its own methods, or by a statement (<see cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/>).
/// It owns the tables that SQL makes, in memory, until it is disposed; one without any need not be.
/// </remarks>
public sealed partial class SqlCatalog : IDisposable
{
    private readonly Kernel.SqlCatalog _tables = new();

    /// <summary>
    /// The time zone of the catalog's queries: an IANA name (<c>Asia/Tokyo</c>), a fixed offset (<c>+09:00</c>) or <c>UTC</c>, which it is unless said: never the machine's. The days and
    /// hours of a <c>TIMESTAMPTZ</c> (a <see cref="DateTimeOffset"/>, an instant of a file) are those its clocks show, a <c>TIMESTAMP</c> beside one is what they show, and
    /// <c>current_date</c> is their day.
    /// </summary>
    /// <exception cref="ArgumentException">There is no such time zone.</exception>
    public string TimeZone
    {
        get => _tables.TimeZone;
        init
        {
            ArgumentNullException.ThrowIfNull(value);
            if (TimeZoneOffsets.For(value) is null) throw new ArgumentException($"There is no time zone '{value}': name one of the IANA database, as Asia/Tokyo, UTC, or a fixed offset, as +09:00.", nameof(value));
            _tables.TimeZone = value;
        }
    }

    /// <summary>
    /// Whether the text of a query may name files itself: <c>SELECT * FROM 'sales/*.parquet'</c>, <c>FROM read_csv('sales.csv', delim := ';')</c>. False unless said: whoever writes the text then
    /// reads what the program may read, which the program alone knows to be right. No text changes it. What <see cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/> writes does not ask for it, what it reads does.
    /// </summary>
    public bool AllowFileReads { get; init; }

    /// <summary>Adds files (<c>Query.ScanParquet(path)</c>) or a SQL query (<c>catalog.Query(sql)</c>), which reads its tables anew each time, as a table.</summary>
    /// <param name="name">The table's name, found in any case.</param>
    /// <param name="query">Its rows.</param>
    /// <exception cref="ArgumentException">There is a table of this name, or the query reads one of this name itself.</exception>
    public void Add(string name, Query query)
    {
        ArgumentNullException.ThrowIfNull(query);
        Add(name, query.Statement);
    }

    /// <summary>Adds rows held in memory as a table. The frame stays the caller's: a query that begins once it is disposed fails.</summary>
    /// <param name="name">The table's name, found in any case.</param>
    /// <param name="frame">Its rows.</param>
    /// <exception cref="ArgumentException">There is a table of this name.</exception>
    public void Add(string name, DataFrame frame)
    {
        ArgumentNullException.ThrowIfNull(frame);
        Add(name, frame.Rows.Table);
    }

    /// <summary>Adds rows of a type as a table: files (<c>Query.ScanCsv&lt;Sale&gt;(path)</c>), rows in memory (<c>Query.ScanRows(list)</c>, a <see cref="DataFrame{T}"/>), either with the steps of a LINQ query. Its columns are the members of <typeparamref name="T"/>; of a type that is one value, one named as the column the values come from, else <c>value</c>.</summary>
    /// <param name="name">The table's name, found in any case.</param>
    /// <param name="query">Its rows.</param>
    /// <exception cref="ArgumentException">There is a table of this name, or the query is another provider's (<c>list.AsQueryable()</c>).</exception>
    /// <exception cref="NotSupportedException">The query is not the engine's as a whole.</exception>
    public void Add<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string name, IQueryable<T> query)
    {
        ArgumentNullException.ThrowIfNull(query);
        if ((query as Query<T> ?? (query as DataFrame<T>)?.Query) is not { } own) throw new ArgumentException($"The query is a {ClrTypeHelper.NameOf(query.GetType())}, which the engine cannot take in: read its rows, and give them with Query.ScanRows(rows).", nameof(query));
        Add(name, LiveTable.Of(() => ValueNames.Named<T>(own.AsTable(), Uuids.Of<T>)));
    }

    /// <summary>Not to be called: a table is a query, <c>Query.ScanParquet(path)</c> for files.</summary>
    [Obsolete(TextIsNoTable, error: true), EditorBrowsable(EditorBrowsableState.Never)]
    public void Add(string name, string path) => throw new NotSupportedException(TextIsNoTable);

    private const string TextIsNoTable = "A text is no table. Files are read by their format: catalog.Add(name, Query.ScanParquet(path)), ScanCsv(path), ScanJson(path), ... A view is a query of the catalog: catalog.Add(name, catalog.Query(sql)).";

    private void Add(string name, ILogicalTableSource table)
    {
        EnsureIsFree(name);
        _tables.Register(name, table is MemoryBatchSource rows ? rows.Named(name) : table);
        if (table is not PlannedTable query) return;
        try
        {
            _ = query.Latest; // one that read a table of this name reads itself now
        }
        catch (InvalidOperationException e)
        {
            _tables.Unregister(name);
            throw new ArgumentException(e.Message, nameof(table), e);
        }
        catch
        {
            _tables.Unregister(name);
            throw;
        }
    }

    /// <summary>Removes a table, a view or a catalog that was added, whoever made it. A query that reads it fails from then on, until there is one of this name again.</summary>
    /// <returns>Whether there was one.</returns>
    public bool Remove(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        bool was = _tables.Unregister(name);
        LetGo();
        return was;
    }

    /// <summary>
    /// Adds a function of .NET code, which the catalog's queries call by its name: <c>catalog.AddFunction("band", Planning.Band)</c>, <c>catalog.AddFunction("rate", (double need) => need * factor)</c>,
    /// then <c>SELECT band(need), count(*) FROM sales GROUP BY band(need)</c>.
    /// </summary>
    /// <param name="name">Its name, found in any case. There is one function of a name, and none of SQL's own may be hidden.</param>
    /// <param name="function">
    /// A method's name, a lambda with its parameters' types, or a delegate. It takes numbers, <see cref="bool"/>, <see cref="string"/>, <see cref="char"/>, dates and times, <see cref="Guid"/>, enums (their names, in SQL), or one of them or null; several of them, <c>double[]</c>, or of objects of them, for a list: <c>at_rank(list(need), 0.9)</c>, <c>unmet(list({'step': step, 'need': need}), 40)</c>. It gives one of all these.
    /// A method with overloads needs the one meant, <c>(Func&lt;double, string&gt;)Planning.Band</c>.
    /// </param>
    /// <remarks>
    /// A value is given as the parameter has it, or widened where that loses nothing in SQL (an <c>INTEGER</c> for a <see cref="double"/>); any other needs a <c>CAST</c>. A null for a parameter without room for one gives null, without a call. Several threads call it at the same time, on rows
    /// in no order, and it is taken to give the same for the same values. What it throws is the query's failure, as it is.
    /// </remarks>
    /// <exception cref="ArgumentException">There is a function of this name, SQL has one itself, or the engine cannot call this one: the message says why.</exception>
    public void AddFunction(string name, Delegate function)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(function);
        if (!_tables.RegisterFunction(name, SqlFrontend.Function(name, function))) throw new ArgumentException($"The catalog has a function '{name}' (case does not tell names apart, nor do parameters). Remove it first to put another in its place.", nameof(name));
    }

    /// <summary>Removes a function. A query that calls it fails from then on, until there is one of this name again.</summary>
    /// <returns>Whether there was one.</returns>
    public bool RemoveFunction(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        return _tables.UnregisterFunction(name);
    }

    /// <summary>
    /// A query written in SQL over the catalog's tables. The text is read and its names and types are resolved here. It is a statement, no rows: each time it runs (<c>ToList&lt;T&gt;()</c>, <c>ToDataReader()</c>) it
    /// reads the tables there are then, and a run that has begun goes on over those it began with. Rows that are to stay as they are now are a frame: <c>ToDataFrame()</c>.
    /// </summary>
    /// <param name="sql">
    /// One query (<c>SELECT</c>, <c>WITH</c>), without statements that write (<c>COPY</c>: <c>Execute</c>); or what tells of the catalog in rows of its own: <c>SHOW TABLES</c> (each name and its kind: <c>TABLE</c>, made by SQL, <c>VIEW</c>,
    /// or <c>ADDED</c> by the program, or a <c>CATALOG</c> with tables of its own), <c>SHOW TABLES FROM lake</c> (those of such a one), <c>DESCRIBE sales</c>, <c>DESCRIBE SELECT ...</c> (the columns: name, type, whether one may hold a null, default), and <c>EXPLAIN</c> before a query or a statement that writes rows, which is
    /// not run (a line of the plan in each row: <see cref="Query.Explain"/>).
    /// </param>
    /// <param name="parameters">
    /// The values of the <c>@name</c>s in the text: <c>("from", day)</c>. Numbers, texts, booleans, dates, times, lengths of time, Guids, bytes and nulls, and lists of them
    /// (<c>id IN @ids</c>), which are copied here. An empty list holds nothing: <c>IN</c> is false and <c>NOT IN</c> true. Of a list with a null in it <c>NOT IN</c> gives no row, as SQL has it.
    /// (<c>&lt;@</c> with a name right behind it is less than a parameter; the operator that asks whether a list holds another has a space behind it.)
    /// <c>$name</c> is the same as <c>@name</c>, <c>$1</c> the parameter named "1", and the n-th <c>?</c> the one named "n".
    /// </param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">The text is not a query over these tables, or names a parameter not given: the message shows the place.</exception>
    /// <exception cref="ArgumentException">A parameter is not in the text, given twice, or of a type SQL has no value of.</exception>
    public Query Query(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return Query(sql, (Kernel.SqlHole[])[], parameters);
    }

    /// <summary>
    /// The same, waiting for the files the text itself names (<see cref="AllowFileReads"/>) without holding a thread: their list and what tells their columns is read here. A query over the catalog's tables alone reads nothing yet.
    /// </summary>
    /// <inheritdoc cref="Query(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task<Query> QueryAsync(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => QueryAsync(sql, CancellationToken.None, parameters);

    /// <inheritdoc cref="QueryAsync(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task<Query> QueryAsync(string sql, CancellationToken cancellationToken, params ReadOnlySpan<(string Name, object? Value)> parameters) => QueryAsync(Read(sql, false, [], parameters), true, cancellationToken).AsTask();

    /// <inheritdoc cref="QueryAsync(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task<Query> QueryAsync(SqlInterpolatedStringHandler sql, CancellationToken cancellationToken = default) => QueryAsync(Read(sql.Text, false, sql.Holes, []), true, cancellationToken).AsTask();

    /// <summary>
    /// A query written as an interpolated text, whose values are parameters: <c>catalog.Query($"SELECT * FROM sales WHERE day >= {day} AND shop IN {shops}")</c>. None of them is ever read as SQL, so a value stands
    /// where a value may: not for the name of a table or a column, nor inside quotes. A text kept in a <see cref="string"/> first is a text like any other, its values put into it.
    /// </summary>
    /// <param name="sql">One query (<c>SELECT</c>, <c>WITH</c>), its values in the holes: what a parameter may be.</param>
    /// <param name="parameters">The values of parameters by name (<c>@name</c>), where the text has some too.</param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">The text is not a query over these tables, or a value stands where none may: the message shows the place.</exception>
    /// <exception cref="ArgumentException">A value is of a type SQL has no value of.</exception>
    public Query Query(SqlInterpolatedStringHandler sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => Query(sql.Text, sql.Holes, parameters);

    /// <summary>
    /// The interpolated form for F#, whose <c>$"..."</c> is a plain text wherever a method takes one, the values put into it as SQL: <c>catalog.QueryInterpolated($"SELECT * FROM sales WHERE day >= {day}")</c>.
    /// C# makes parameters of the values for <see cref="Query(SqlInterpolatedStringHandler, ReadOnlySpan{ValueTuple{string, object}})"/> by itself.
    /// </summary>
    /// <param name="sql">One query (<c>SELECT</c>, <c>WITH</c>), its values in the holes: what a parameter may be.</param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">The text is not a query over these tables, or a value stands where none may: the message shows the place.</exception>
    /// <exception cref="ArgumentException">A value is of a type SQL has no value of.</exception>
    /// <exception cref="FormatException">A value is written with a width or a format.</exception>
    public Query QueryInterpolated(FormattableString sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        SqlInterpolatedStringHandler read = SqlInterpolatedStringHandler.Of(sql);
        return Query(read.Text, read.Holes, []);
    }

    /// <inheritdoc cref="QueryInterpolated"/>
    public Task<Query> QueryInterpolatedAsync(FormattableString sql, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sql);
        SqlInterpolatedStringHandler read = SqlInterpolatedStringHandler.Of(sql);
        return QueryAsync(Read(read.Text, false, read.Holes, []), true, cancellationToken).AsTask();
    }

    /// <summary>
    /// Runs a statement: one that makes tables and views or changes them, one that writes files, or one that makes or removes a function (see the remarks). It is done whole or not at all.
    /// <code>
    /// catalog.Execute("CREATE TABLE stock (id INTEGER NOT NULL, qty INTEGER DEFAULT 0)");
    /// catalog.Execute("INSERT INTO stock SELECT id, sum(qty) FROM deliveries GROUP BY id");
    /// catalog.Execute("UPDATE stock SET qty = qty - @sold WHERE id = @id", ("sold", 3), ("id", 7));
    /// </code>
    /// </summary>
    /// <remarks>
    /// <para>Tables are made by <c>CREATE TABLE t (column type [NOT NULL] [DEFAULT value], ...)</c> and <c>CREATE TABLE t AS SELECT ...</c>, and changed by <c>INSERT INTO</c>, <c>UPDATE</c>, <c>DELETE FROM</c>,
    /// <c>MERGE INTO</c>, <c>TRUNCATE</c> and <c>ALTER TABLE</c>. They are held in memory and go with the catalog (<see cref="Dispose"/>). What the program added (<see cref="Add(string, Query)"/>) is never changed by a text, but for the tables of a lakehouse that it may write
    /// (<see cref="Lakehouse.Delta"/>): <c>CREATE TABLE lake.t ... PARTITIONED BY (day)</c>, <c>INSERT INTO lake.t</c>.
    /// A query made before reads the tables as they are each time it runs; rows that are to stay as they were are a frame (<see cref="Query.ToDataFrame"/>).</para>
    /// <para><c>CREATE VIEW v AS SELECT ...</c> keeps the query's text, which is read anew each time: rows inserted later are seen, as by a query added by <see cref="Add(string, Query)"/>.</para>
    /// <para><c>COPY table | (query) TO 'path' (options)</c> writes there and then:
    /// <c>catalog.Execute("COPY (SELECT * FROM sales WHERE paid) TO 'paid.parquet' (COMPRESSION zstd)")</c>. The format is the path's extension, or <c>FORMAT</c>: PARQUET, CSV, JSON, ARROW, AVRO, XLSX.
    /// One file is there whole or not at all, as <see cref="Query.WriteParquet(string, Seseragi.Files.Parquet.ParquetWriteOptions)"/> has it; with <c>PARTITION_BY (year, month)</c> files are written under the path, which fails where
    /// some are there already, unless <c>APPEND</c> is said, which adds to them, or <c>OVERWRITE</c>, which deletes every file under the path once the new ones are written. A text given to <c>Query</c> never writes.</para>
    /// <para><c>CREATE FUNCTION band(x DOUBLE) RETURNS VARCHAR RETURN CASE WHEN x > 10 THEN 'high' ELSE 'low' END</c> makes a function of an expression of its parameters, which the catalog's queries call as one of <see cref="AddFunction"/>;
    /// <c>CREATE FUNCTION band(x) AS ...</c> (or <c>MACRO</c>) one that takes values of any type its body has a meaning for. <c>CREATE OR REPLACE</c> puts it in the place of another, <c>DROP FUNCTION [IF EXISTS] band</c> takes one away.
    /// It lives as long as the catalog. A function keeps the functions it was made with.</para>
    /// </remarks>
    /// <param name="sql">The statement.</param>
    /// <param name="parameters">The values of the <c>@name</c>s in the text, which may be the path and what options are given, too.</param>
    /// <returns>How many rows were written, inserted, updated or deleted, by <c>MERGE</c> all of these together: 0 for a statement that makes, alters or removes something.</returns>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">The text is no such statement over these tables, an option is none of the format's, or a row may not be there as it would be: the message shows the place. Nothing was written or changed.</exception>
    /// <exception cref="ArgumentException">A parameter is not in the text, given twice, or of a type SQL has no value of.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was written or changed.</exception>
    /// <exception cref="IOException">Files are there already.</exception>
    public long Execute(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => DualMode.Sync(RunAsync(Read(sql, true, [], parameters), false, CancellationToken.None));

    /// <summary>The same, written as an interpolated text whose values are parameters: <c>catalog.Execute($"COPY (SELECT * FROM sales WHERE day = {day}) TO {path}")</c>.</summary>
    /// <inheritdoc cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public long Execute(SqlInterpolatedStringHandler sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => DualMode.Sync(RunAsync(Read(sql.Text, true, sql.Holes, parameters), false, CancellationToken.None));

    /// <inheritdoc cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task<long> ExecuteAsync(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => ExecuteAsync(sql, CancellationToken.None, parameters);

    /// <inheritdoc cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task<long> ExecuteAsync(string sql, CancellationToken cancellationToken, params ReadOnlySpan<(string Name, object? Value)> parameters) => RunAsync(Read(sql, true, [], parameters), true, cancellationToken).AsTask();

    /// <inheritdoc cref="Execute(SqlInterpolatedStringHandler, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task<long> ExecuteAsync(SqlInterpolatedStringHandler sql, CancellationToken cancellationToken = default) => RunAsync(Read(sql.Text, true, sql.Holes, []), true, cancellationToken).AsTask();

    /// <summary>The interpolated form for F# (see <see cref="QueryInterpolated"/>): <c>catalog.ExecuteInterpolated($"COPY sales TO {path}")</c>.</summary>
    /// <inheritdoc cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public long ExecuteInterpolated(FormattableString sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        SqlInterpolatedStringHandler read = SqlInterpolatedStringHandler.Of(sql);
        return DualMode.Sync(RunAsync(Read(read.Text, true, read.Holes, []), false, CancellationToken.None));
    }

    /// <inheritdoc cref="ExecuteInterpolated"/>
    public Task<long> ExecuteInterpolatedAsync(FormattableString sql, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sql);
        SqlInterpolatedStringHandler read = SqlInterpolatedStringHandler.Of(sql);
        return RunAsync(Read(read.Text, true, read.Holes, []), true, cancellationToken).AsTask();
    }

    /// <summary>
    /// The statements of a text, in their order, each ended by a <c>;</c>: queries, and what <see cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/> runs. The whole text is read here, and nothing of it is run:
    /// each statement is, by a method of its own, and finds the tables there are then.
    /// <code>
    /// foreach (SqlStatement statement in catalog.Statements(File.ReadAllText("report.sql"), ("day", day)))
    /// {
    ///     if (statement.GivesRows) statement.Query().Show();
    ///     else Console.WriteLine($"{statement.Execute()} rows");
    /// }
    /// </code>
    /// </summary>
    /// <param name="sql">The text. One of comments alone has no statement.</param>
    /// <param name="parameters">The values of the <c>@name</c>s in the text, each for all its statements; a <c>?</c> counts from the start of the text.</param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">A part of the text is no statement, or names a parameter not given: the message shows the place in the whole text.</exception>
    /// <exception cref="ArgumentException">A parameter is not in the text, given twice, or of a type SQL has no value of.</exception>
    public IReadOnlyList<SqlStatement> Statements(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return Statements(sql, [], parameters);
    }

    /// <summary>The same, written as an interpolated text whose values are parameters.</summary>
    /// <inheritdoc cref="Statements(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public IReadOnlyList<SqlStatement> Statements(SqlInterpolatedStringHandler sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => Statements(sql.Text, sql.Holes, parameters);

    /// <summary>
    /// Runs the statements of a text one after another: <c>catalog.ExecuteAll(File.ReadAllText("schema.sql"))</c>. The whole text is read before the first is run. The first that fails ends it, and what those before it did stays.
    /// </summary>
    /// <param name="sql">The text: statements as <see cref="Execute(string, ReadOnlySpan{ValueTuple{string, object}})"/> runs them. One that gives rows, which nobody would read, is refused before any is run (<see cref="Statements(string, ReadOnlySpan{ValueTuple{string, object}})"/>).</param>
    /// <param name="parameters">The values of the <c>@name</c>s in the text, each for all its statements.</param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">A part of the text is no statement, gives rows, or fails as it is run: the message shows the place in the whole text.</exception>
    /// <exception cref="ArgumentException">A parameter is not in the text, given twice, or of a type SQL has no value of.</exception>
    public void ExecuteAll(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => DualMode.Sync(RunAllAsync(Statements(sql, parameters), false, CancellationToken.None));

    /// <summary>The same, written as an interpolated text whose values are parameters.</summary>
    /// <inheritdoc cref="ExecuteAll(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public void ExecuteAll(SqlInterpolatedStringHandler sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => DualMode.Sync(RunAllAsync(Statements(sql, parameters), false, CancellationToken.None));

    /// <inheritdoc cref="ExecuteAll(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task ExecuteAllAsync(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => ExecuteAllAsync(sql, CancellationToken.None, parameters);

    /// <inheritdoc cref="ExecuteAll(string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task ExecuteAllAsync(string sql, CancellationToken cancellationToken, params ReadOnlySpan<(string Name, object? Value)> parameters) => RunAllAsync(Statements(sql, parameters), true, cancellationToken).AsTask();

    /// <inheritdoc cref="ExecuteAll(SqlInterpolatedStringHandler, ReadOnlySpan{ValueTuple{string, object}})"/>
    public Task ExecuteAllAsync(SqlInterpolatedStringHandler sql, CancellationToken cancellationToken = default) => RunAllAsync(Statements(sql), true, cancellationToken).AsTask();

    private SqlStatement[] Statements(string text, Kernel.SqlHole[] holes, ReadOnlySpan<(string Name, object? Value)> parameters) =>
        [.. SqlFrontend.ReadAll(text, holes, parameters.ToArray()!).Select(s => new SqlStatement(this, s))];

    private static async ValueTask<bool> RunAllAsync(IReadOnlyList<SqlStatement> statements, bool async, CancellationToken cancellationToken)
    {
        foreach (SqlStatement statement in statements) statement.EnsureIsRun("ExecuteAll");
        foreach (SqlStatement statement in statements) await statement.RunAsync(async, cancellationToken).ConfigureAwait(false);
        return true;
    }

    private static SqlStatementText Read(string text, bool isRun, Kernel.SqlHole[] holes, ReadOnlySpan<(string Name, object? Value)> parameters)
    {
        ArgumentNullException.ThrowIfNull(text);
        return SqlFrontend.Read(text, isRun, holes, parameters.ToArray()!);
    }

    private Query Query(string text, Kernel.SqlHole[] holes, ReadOnlySpan<(string Name, object? Value)> parameters) => DualMode.Sync(QueryAsync(Read(text, false, holes, parameters), false, CancellationToken.None));

    internal async ValueTask<Query> QueryAsync(SqlStatementText statement, bool async, CancellationToken cancellationToken)
    {
        // (Files it names are looked up each time it runs; those a view names later are opened then.)
        FoundTables files = [];
        Kernel.SqlReading reading = await ReadingAsync(statement, files, async, cancellationToken).ConfigureAwait(false);
        return new((PlannedTable)LiveTable.Of(() => Made(reading), () => Made(DualMode.Sync(FilesAsync(statement, files, false, CancellationToken.None)))));

        (ILogicalTableSource, Func<bool>) Made(Kernel.SqlReading read)
        {
            if (statement.ShownFrom?.Value is { } shown)
            {
                long then = _tables.Version;
                return (TableAsk.Latest(Listing(statement, shown, files)), () => _tables.Version == then);
            }
            PlannedTable table = Bound(read, statement);
            if (statement.Query?.Value is not null) return (table, read.IsSame());
            // (What tells of the catalog hangs on all there is in it.)
            long version = _tables.Version;
            return (table, () => _tables.Version == version);
        }
    }

    // A statement that gives rows, over the tables there are.
    private PlannedTable Bound(Kernel.SqlReading reading, SqlStatementText statement)
    {
        if (statement.ShowsTables) return Shown(SqlFrontend.Listed(_tables));
        if (statement.Describes) return Told(["column_name", "column_type", "null", "default", "comment"], [.. SqlFrontend.Described(reading, statement).Select(static c => (string?[])[c.Item1, c.Item2, c.Item3 ? "YES" : "NO", c.Item4, c.Item5])]);
        if (statement.ShowsProperties) return Told(["key", "value"], [.. SqlFrontend.Properties(reading, statement).Select(static p => (string?[])[p.Item1, p.Item2])]);
        if (statement.Explained?.Value is { } explained) return Told(["plan"], [.. Explained(reading, explained).Split('\n').Select(static line => (string?[])[line])]);
        return SqlFrontend.Table(reading, statement);
    }

    // Rows of texts (without a type of their own: Native AOT has no code to write one by), in the order they are given.
    private static PlannedTable Told(string[] columns, string?[][] rows)
    {
        Schema schema = new([.. columns.Select((c, i) => new Field(c, StringViewType.Default, System.Array.Exists(rows, r => r[i] is null)))], null);
        MemoryBatchSource table = new("rows", schema, rows.Length == 0 ? [] : [new RecordBatch(schema, [.. columns.Select((_, i) => Column(i))], rows.Length)]);
        return SqlFrontend.Table(table.Name, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), [SourceBinding.NewTable(table)]);

        IArrowArray Column(int at)
        {
            using NativeBinaryViewBuilder texts = new(StringViewType.Default);
            foreach (string?[] row in rows)
            {
                if (row[at] is { } text) texts.Append(Encoding.UTF8.GetBytes(text));
                else texts.AppendNull();
            }
            return texts.ExportArray();
        }
    }

    // The plan of a query, or that of the rows a statement would write or leave; nothing is changed by it.
    private string Explained(Kernel.SqlReading reading, SqlStatementText statement)
    {
        if (statement.Query?.Value is not null && !statement.IsCopy) return new Query(SqlFrontend.Table(reading, statement)).Explain();
        if (statement.IsCopy) return Plan(SqlFrontend.Table(reading, statement), "Copy to files");
        if (statement.Merge?.Value is not null)
        {
            Kernel.SqlChange merged = SqlFrontend.Merge(reading, statement, SqlFrontend.MergeSource(reading, statement));
            return Plan(merged.Rows.Value, "Merge into " + merged.Name);
        }
        if (SqlFrontend.TryUpdate(reading, statement)?.Value is { } update)
        {
            // (Of every batch: which have a row that is taken is known once the first step was run.)
            HeldRows rowsOf = RowsOf(update.Name)!;
            using RowMarks none = new(rowsOf.Starts);
            using HeldRows marked = Marked(rowsOf, none, [.. Enumerable.Range(0, rowsOf.Batches)]);
            return Plan(SqlFrontend.Changed(update, marked.Table).Rows.Value, "Update " + update.Name) + "\n" + Plan(update.Taken, "The rows it takes");
        }
        if (SqlFrontend.Change(reading, statement)?.Value is not { } change) return "Nothing is done: there is one of this name";
        string does = (change.Appends, change.Counted) switch
        {
            (true, _) => "Insert into ",
            (_, Kernel.SqlCounted.Marked) => "Update ",
            (_, Kernel.SqlCounted.Removed) => "Delete from ",
            _ => "Create table ",
        };
        return change.Rows?.Value is { } rows ? Plan(rows, does + change.Name) : does + change.Name + ": no rows are read";

        static string Plan(PlannedTable rows, string above) => PlanRun.Explain(DualMode.Sync(new Query(rows).PlannedAsync(false, CancellationToken.None)), above);
    }

    internal async ValueTask<long> RunAsync(SqlStatementText statement, bool async, CancellationToken cancellationToken)
    {
        if (statement.Outside is not null) return await DeltaWrite.RetriedAsync((async, ct) => WriteAsync(statement, async, ct), async, cancellationToken).ConfigureAwait(false);
        Kernel.SqlReading reading = await ReadingAsync(statement, [], async, cancellationToken).ConfigureAwait(false);
        return statement.IsCopy
            ? await new CopyRun(SqlFrontend.Copy(reading, statement)).RunAsync(async, cancellationToken).ConfigureAwait(false)
            : await ChangeAsync(reading, statement, async, cancellationToken).ConfigureAwait(false);
    }

    // The catalog for a statement: the files that its text names are opened, and those of the views it reads; all of a text are understood before the first is looked for, and those read alike are opened once.
    private ValueTask<Kernel.SqlReading> ReadingAsync(SqlStatementText statement, FoundTables alike, bool async, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return FilesAsync(statement, alike, async, cancellationToken);
    }

    // The same, for a query made before the catalog was disposed too: what the program added is still there.
    private async ValueTask<Kernel.SqlReading> FilesAsync(SqlStatementText statement, FoundTables alike, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Dictionary<Kernel.SqlFiles, ILogicalTableSource> opened = [];
        Dictionary<string, Kernel.SqlOutside> outside = [];
        HashSet<string> views = new(StringComparer.OrdinalIgnoreCase);
        if (statement.ShownFrom?.Value is { } shown)
        {
            CatalogListing listing = Listing(statement, shown, alike);
            await LiveTables.PlanAsync(() => TableAsk.Latest(listing), async, cancellationToken).ConfigureAwait(false);
        }
        Queue<(string Text, Kernel.SqlReads Reads)> texts = new([(statement.Text, statement.Reads)]);
        while (texts.TryDequeue(out (string Text, Kernel.SqlReads Reads) text))
        {
            SqlFilesText[] files = [.. text.Reads.Files.Select(f => new SqlFilesText(f, text.Text))];
            if (files is [var first, ..] && !AllowFileReads)
            {
                throw first.Error(first.Span, "This catalog does not let the text of a query name files",
                    "The program does, where it trusts whoever writes the text with every file it may read: new SqlCatalog { AllowFileReads = true }. Or it adds the file as a table: catalog.Add(\"sales\", Query.ScanParquet(path)).");
            }
            FileRead[] reads = [.. files.Select(static f => new FileRead(f))];
            for (int i = 0; i < reads.Length; i++)
            {
                (object?, string) key = (null, files[i].Key);
                if (!alike.TryGetValue(key, out ILogicalTableSource? table)) alike[key] = table = await reads[i].OpenAsync(async, cancellationToken).ConfigureAwait(false);
                opened[text.Reads.Files[i]] = table;
            }
            foreach (var parts in text.Reads.Tables)
            {
                if (parts.Length > 1)
                {
                    string written = Kernel.SqlNameText.written(parts);
                    if (!outside.ContainsKey(written) && await OutsideAsync(parts, alike, async, cancellationToken).ConfigureAwait(false) is { } table) outside.Add(written, table);
                    continue;
                }
                string name = parts.Head.Text;
                if (!views.Add(name)) continue;
                if (_tables.ViewOf(name)?.Value is { } view) texts.Enqueue((view.Text, view.Reads));
                else if (_tables.GivenOf(name)?.Value is { } given) await LiveTables.PlanAsync(() => LookedAt(given), async, cancellationToken).ConfigureAwait(false);
            }
        }
        Kernel.SqlReading reading = SqlFrontend.Reading(_tables, EngineBackend.Instance, opened, outside, ListTable);
        if (statement.Outside?.Value is { } changed) reading.Target = await TargetAsync(statement, changed, async, cancellationToken).ConfigureAwait(false);
        return reading;

        // (Files it reads are looked up for it. What is wrong with it is told where the text reads it, if it does: a common table expression may have its name.)
        static ILogicalTableSource LookedAt(ILogicalTableSource given)
        {
            try
            {
                return TableAsk.Latest(given);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                return given;
            }
        }
    }

    // The table of a list's values. (Each type by name: code for one is made at compile time, which Native AOT needs.)
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Of the members a type of rows keeps, those of a Guid name an enum of its own, whose values nothing asks for.")]
    private static ILogicalTableSource? ListTable(System.Array values) => values switch
    {
        string?[] texts => new RowsSource<string?>(texts),
        int[] numbers => new RowsSource<int>(numbers),
        int?[] numbers => new RowsSource<int?>(numbers),
        long[] numbers => new RowsSource<long>(numbers),
        long?[] numbers => new RowsSource<long?>(numbers),
        DateOnly[] days => new RowsSource<DateOnly>(days),
        DateOnly?[] days => new RowsSource<DateOnly?>(days),
        Guid[] uuids => Uuids.Of<Guid>(new RowsSource<Guid>(uuids)),
        Guid?[] uuids => Uuids.Of<Guid?>(new RowsSource<Guid?>(uuids)),
        _ => null,
    };
}
